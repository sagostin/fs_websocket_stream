package bridge

import (
	"bufio"
	"context"
	cryptorand "crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// ESLEvent is a parsed FreeSWITCH event (from `event json`).
type ESLEvent struct {
	Name    string            // e.g. CHANNEL_ANSWER
	Headers map[string]string // full header set (Unique-ID, Caller-Caller-ID-Number, ...)
}

// UUID returns the channel Unique-ID header, if present.
func (e ESLEvent) UUID() string { return e.Headers["Unique-ID"] }

// ErrESLDisconnected reports that the event socket dropped before a command's
// outcome was known.
var ErrESLDisconnected = errors.New("esl: connection lost")

// ESLAPI is the subset of the ESL client used by the control server.
type ESLAPI interface {
	// API executes a FreeSWITCH API command (e.g. "uuid_kill <uuid>") and
	// returns the reply text (e.g. "+OK ..."). Replies in which FreeSWITCH
	// reports a failure ("-ERR ..." or "-USAGE ...") are returned as errors.
	API(ctx context.Context, cmd string) (string, error)
	// Events streams subscribed channel events for the life of the client.
	Events() <-chan ESLEvent
}

// ESLBackgroundAPI is optionally implemented by an ESLAPI that can run a
// command without blocking others. ControlServer uses it for originate.
type ESLBackgroundAPI interface {
	BgAPI(ctx context.Context, cmd string) (<-chan BgResult, error)
}

// eslMessage is one framed ESL protocol message.
type eslMessage struct {
	headers map[string]string
	body    []byte
}

// ESLClient is a minimal inbound Event Socket Library client with automatic
// reconnection. One instance serves the whole bridge process.
type ESLClient struct {
	addr     string
	password string
	events   []string

	conn   *eslConn
	connMu sync.RWMutex
	ready  atomic.Bool // handshake + subscription complete

	eventsCh chan ESLEvent
	done     chan struct{}
}

// NewESLClient creates a client for the given FreeSWITCH event socket.
// eventNames are subscribed after every (re)connect, e.g.
// []string{"CHANNEL_CREATE", "CHANNEL_ANSWER", "CHANNEL_HANGUP_COMPLETE"}.
func NewESLClient(addr, password string, eventNames []string) *ESLClient {
	return &ESLClient{
		addr:     addr,
		password: password,
		events:   eventNames,
		eventsCh: make(chan ESLEvent, 256),
		done:     make(chan struct{}),
	}
}

// Run connects and keeps the connection alive until ctx is cancelled,
// reconnecting with jittered exponential backoff on failure.
func (c *ESLClient) Run(ctx context.Context) {
	const maxBackoff = 30 * time.Second
	backoff := 2 * time.Second
	for {
		if ctx.Err() != nil {
			return
		}
		err := c.connectAndServe(ctx)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			fmt.Printf("esl disconnected: %v\n", err) // stderr-equivalent minimal
		}
		// Jittered backoff so reconnects don't thunder against the FS.
		jitter := time.Duration(rand.Int63n(int64(backoff)))
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff + jitter):
		}
		backoff *= 2
		if backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
}

// Close stops the client.
func (c *ESLClient) Close() {
	select {
	case <-c.done:
	default:
		close(c.done)
	}
	c.connMu.Lock()
	if c.conn != nil {
		c.conn.Close()
	}
	c.connMu.Unlock()
}

func (c *ESLClient) connectAndServe(ctx context.Context) error {
	d := net.Dialer{Timeout: 5 * time.Second}
	netConn, err := d.DialContext(ctx, "tcp", c.addr)
	if err != nil {
		return fmt.Errorf("esl dial: %w", err)
	}
	conn := &eslConn{Conn: netConn, jobs: make(map[string]chan BgResult)}

	c.connMu.Lock()
	c.conn = conn
	c.connMu.Unlock()
	defer func() {
		c.connMu.Lock()
		if c.conn == conn {
			c.conn = nil
		}
		c.connMu.Unlock()
		conn.shutdown()
	}()

	r := bufio.NewReader(conn)

	// Greeting: "auth/request"
	greet, err := readESLMessage(r)
	if err != nil {
		return fmt.Errorf("esl greeting: %w", err)
	}
	if !strings.Contains(greet.headers["Content-Type"], "auth/request") && len(greet.headers) > 0 {
		return fmt.Errorf("esl: unexpected greeting: %v", greet.headers)
	}

	if err := writeESLCommand(conn, "auth "+c.password); err != nil {
		return err
	}
	reply, err := readESLMessage(r)
	if err != nil {
		return fmt.Errorf("esl auth reply: %w", err)
	}
	if !strings.Contains(reply.headers["Reply-Text"], "+OK") {
		return fmt.Errorf("esl auth failed: %s", reply.headers["Reply-Text"])
	}

	// Subscribe to events in JSON form. BACKGROUND_JOB carries BgAPI results.
	if err := writeESLCommand(conn, "event json "+strings.Join(append([]string{"BACKGROUND_JOB"}, c.events...), " ")); err != nil {
		return err
	}
	if _, err := readESLMessage(r); err != nil { // subscribe ack
		return fmt.Errorf("esl subscribe reply: %w", err)
	}

	c.ready.Store(true)
	defer c.ready.Store(false)

	// Read loop until failure.
	for {
		msg, err := readESLMessage(r)
		if err != nil {
			return err
		}
		switch msg.headers["Content-Type"] {
		case "command/reply", "api/response":
			conn.deliverReply(msg)
		case "text/event-json":
			var headers map[string]string
			if err := json.Unmarshal(msg.body, &headers); err != nil {
				continue
			}
			if headers["Event-Name"] == "BACKGROUND_JOB" {
				conn.deliverJob(headers["Job-UUID"], headers["_body"])
				continue
			}
			ev := ESLEvent{Name: headers["Event-Name"], Headers: headers}
			select {
			case c.eventsCh <- ev:
			default:
			}
		case "text/disconnect-notice":
			return errors.New("esl: server disconnect notice")
		}
	}
}

// API executes a FreeSWITCH API command and returns its reply text. It is
// safe for concurrent use. FreeSWITCH runs these commands one at a time per
// connection, so use BgAPI for anything slow (e.g. originate).
func (c *ESLClient) API(ctx context.Context, cmd string) (string, error) {
	ec, err := c.current()
	if err != nil {
		return "", err
	}
	replyCh, err := ec.send("api "+cmd, cmd)
	if err != nil {
		return "", err
	}
	msg, err := c.awaitReply(ctx, replyCh)
	if err != nil {
		return "", err
	}
	if msg.headers["Content-Type"] == "api/response" {
		return apiResult(string(msg.body))
	}
	// command/reply
	if len(msg.body) > 0 {
		return apiResult(string(msg.body))
	}
	return apiResult(msg.headers["Reply-Text"])
}

// BgResult is the outcome of a BgAPI command. Err is ErrESLDisconnected when
// the connection dropped first, in which case the outcome is unknown.
type BgResult struct {
	Reply string
	Err   error
}

// BgAPI starts a FreeSWITCH API command in the background ("bgapi") and
// returns once FreeSWITCH has accepted it. The channel then delivers exactly
// one result. Other commands are not held up meanwhile.
func (c *ESLClient) BgAPI(ctx context.Context, cmd string) (<-chan BgResult, error) {
	ec, err := c.current()
	if err != nil {
		return nil, err
	}
	// Choosing the job id ourselves lets us register for the result before
	// sending, so a fast job cannot finish unobserved.
	job := newUUID()
	result := ec.addJob(job)
	replyCh, err := ec.send("bgapi "+cmd+"\nJob-UUID: "+job, cmd)
	if err != nil {
		ec.dropJob(job)
		return nil, err
	}
	msg, err := c.awaitReply(ctx, replyCh)
	if err == nil {
		_, err = apiResult(msg.headers["Reply-Text"])
	}
	if err != nil {
		ec.dropJob(job)
		return nil, err
	}
	return result, nil
}

func (c *ESLClient) current() (*eslConn, error) {
	c.connMu.RLock()
	defer c.connMu.RUnlock()
	if c.conn == nil || !c.ready.Load() {
		return nil, errors.New("esl: not connected")
	}
	return c.conn, nil
}

func (c *ESLClient) awaitReply(ctx context.Context, replyCh <-chan eslMessage) (eslMessage, error) {
	timeout := time.NewTimer(15 * time.Second)
	defer timeout.Stop()
	select {
	case msg, ok := <-replyCh:
		if !ok {
			return msg, ErrESLDisconnected
		}
		return msg, nil
	case <-ctx.Done():
		return eslMessage{}, ctx.Err()
	case <-c.done:
		return eslMessage{}, errors.New("esl: client closed")
	case <-timeout.C:
		return eslMessage{}, errors.New("esl: api reply timeout")
	}
}

// apiResult trims a reply and turns FreeSWITCH-reported failures into errors.
func apiResult(reply string) (string, error) {
	reply = strings.TrimSpace(reply)
	if strings.HasPrefix(reply, "-ERR") || strings.HasPrefix(reply, "-USAGE") {
		return "", errors.New(reply)
	}
	return reply, nil
}

// eslConn is one authenticated connection and the callers waiting on it.
type eslConn struct {
	net.Conn

	mu     sync.Mutex
	closed bool
	// replies are waiters in send order. The protocol carries no request id,
	// but answers strictly in order, so a caller that gave up must keep its
	// place or its late reply would be taken for the next command's.
	replies []chan eslMessage
	jobs    map[string]chan BgResult // by Job-UUID
}

// send writes a command and returns the channel its reply will arrive on; it
// is closed without a value if the connection drops. userCmd is the
// caller-supplied part: a line break in it would inject protocol lines.
func (ec *eslConn) send(line, userCmd string) (<-chan eslMessage, error) {
	if strings.ContainsAny(userCmd, "\r\n") {
		return nil, errors.New("esl: command contains a line break")
	}
	ec.mu.Lock()
	defer ec.mu.Unlock()
	if ec.closed {
		return nil, ErrESLDisconnected
	}
	if err := writeESLCommand(ec.Conn, line); err != nil {
		ec.Conn.Close() // possibly half-written; force a clean reconnect
		return nil, err
	}
	ch := make(chan eslMessage, 1)
	ec.replies = append(ec.replies, ch)
	return ch, nil
}

func (ec *eslConn) deliverReply(msg eslMessage) {
	ec.mu.Lock()
	defer ec.mu.Unlock()
	if len(ec.replies) == 0 {
		return
	}
	ec.replies[0] <- msg // buffered; never blocks
	ec.replies = ec.replies[1:]
}

func (ec *eslConn) addJob(id string) <-chan BgResult {
	ch := make(chan BgResult, 1)
	ec.mu.Lock()
	defer ec.mu.Unlock()
	if ec.closed {
		ch <- BgResult{Err: ErrESLDisconnected}
		return ch
	}
	ec.jobs[id] = ch
	return ch
}

func (ec *eslConn) dropJob(id string) {
	ec.mu.Lock()
	defer ec.mu.Unlock()
	delete(ec.jobs, id)
}

func (ec *eslConn) deliverJob(id, body string) {
	ec.mu.Lock()
	defer ec.mu.Unlock()
	if ch, ok := ec.jobs[id]; ok {
		reply, err := apiResult(body)
		ch <- BgResult{Reply: reply, Err: err}
		delete(ec.jobs, id)
	}
}

// shutdown closes the connection and releases everyone waiting on it.
func (ec *eslConn) shutdown() {
	ec.Conn.Close()
	ec.mu.Lock()
	defer ec.mu.Unlock()
	ec.closed = true
	for _, ch := range ec.replies {
		close(ch)
	}
	ec.replies = nil
	for id, ch := range ec.jobs {
		ch <- BgResult{Err: ErrESLDisconnected}
		delete(ec.jobs, id)
	}
}

// newUUID returns a random (version 4) UUID.
func newUUID() string {
	var b [16]byte
	_, _ = cryptorand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:])
}

// Events streams subscribed channel events.
func (c *ESLClient) Events() <-chan ESLEvent { return c.eventsCh }

// Ready reports whether the client is connected and subscribed.
func (c *ESLClient) Ready() bool { return c.ready.Load() }

// readESLMessage reads one ESL message: header lines until a blank line,
// then an optional body per Content-Length.
func readESLMessage(r *bufio.Reader) (eslMessage, error) {
	msg := eslMessage{headers: map[string]string{}}
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return msg, err
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			break
		}
		if k, v, ok := strings.Cut(line, ": "); ok {
			msg.headers[k] = v
		} else {
			// Bare command lines like "auth/request".
			msg.headers["Content-Type"] = line
		}
	}
	if cl, ok := msg.headers["Content-Length"]; ok {
		n, err := strconv.Atoi(strings.TrimSpace(cl))
		if err != nil {
			return msg, fmt.Errorf("esl: bad content-length %q", cl)
		}
		msg.body = make([]byte, n)
		if _, err := readFull(r, msg.body); err != nil {
			return msg, err
		}
	}
	return msg, nil
}

func readFull(r *bufio.Reader, buf []byte) (int, error) {
	total := 0
	for total < len(buf) {
		n, err := r.Read(buf[total:])
		total += n
		if err != nil {
			return total, err
		}
	}
	return total, nil
}

func writeESLCommand(conn net.Conn, cmd string) error {
	conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	_, err := conn.Write([]byte(cmd + "\n\n"))
	return err
}
