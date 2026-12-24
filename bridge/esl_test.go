package bridge

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"
)

// fakeESLServer implements just enough of the event socket protocol to test
// the client: auth handshake, api replies, and pushed event-json messages.
type fakeESLServer struct {
	ln       net.Listener
	gotAuths chan string
	gotCmds  chan string
}

func startFakeESL(t *testing.T) *fakeESLServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &fakeESLServer{
		ln:       ln,
		gotAuths: make(chan string, 1),
		gotCmds:  make(chan string, 8),
	}
	t.Cleanup(func() { ln.Close() })
	go s.serve()
	return s
}

func (s *fakeESLServer) addr() string { return s.ln.Addr().String() }

func (s *fakeESLServer) serve() {
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}
		go s.handle(conn)
	}
}

func (s *fakeESLServer) handle(conn net.Conn) {
	defer conn.Close()
	r := bufio.NewReader(conn)

	fmt.Fprint(conn, "auth/request\n\n")

	for {
		msg, err := readESLMessage(r)
		if err != nil {
			return
		}
		cmd := msg.headers["Content-Type"] // bare command line lands here
		switch {
		case strings.HasPrefix(cmd, "bgapi "):
			c, job := strings.TrimPrefix(cmd, "bgapi "), msg.headers["Job-UUID"]
			fmt.Fprintf(conn, "Content-Type: command/reply\nReply-Text: +OK Job-UUID: %s\nJob-UUID: %s\n\n", job, job)
			switch c {
			case "hang": // never finishes
			case "drop":
				return
			case "busy":
				s.pushEvent(conn, `{"Event-Name":"BACKGROUND_JOB","Job-UUID":"`+job+`","_body":"-ERR USER_BUSY\n"}`)
			default:
				s.pushEvent(conn, `{"Event-Name":"BACKGROUND_JOB","Job-UUID":"`+job+`","_body":"+OK `+c+`\n"}`)
			}
		case strings.HasPrefix(cmd, "auth "):
			s.gotAuths <- strings.TrimPrefix(cmd, "auth ")
			fmt.Fprint(conn, "Content-Type: command/reply\nReply-Text: +OK accepted\n\n")
		case strings.HasPrefix(cmd, "event json"):
			fmt.Fprint(conn, "Content-Type: command/reply\nReply-Text: +OK event listener enabled json\n\n")
		case strings.HasPrefix(cmd, "api "):
			c := strings.TrimPrefix(cmd, "api ")
			s.gotCmds <- c
			body := "+OK " + c
			if strings.HasPrefix(c, "uuid_kill missing") {
				body = "-ERR No such channel!\n"
			}
			if c == "slow" {
				time.Sleep(200 * time.Millisecond)
			}
			fmt.Fprintf(conn, "Content-Type: api/response\nContent-Length: %d\n\n%s", len(body), body)
		}
	}
}

// pushEvent sends a text/event-json message to all connected clients.
func (s *fakeESLServer) pushEvent(conn net.Conn, jsonBody string) {
	fmt.Fprintf(conn, "Content-Type: text/event-json\nContent-Length: %d\n\n%s", len(jsonBody), jsonBody)
}

func TestESLClientAuthAndAPI(t *testing.T) {
	srv := startFakeESL(t)

	client := NewESLClient(srv.addr(), "ClueCon", []string{"CHANNEL_ANSWER"})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	defer client.Close()
	go client.Run(ctx)

	// Wait for auth to happen.
	select {
	case pass := <-srv.gotAuths:
		if pass != "ClueCon" {
			t.Fatalf("auth password = %q", pass)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no auth received")
	}

	// Wait for the client to be connected and subscribed.
	deadline := time.Now().Add(3 * time.Second)
	for !client.Ready() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !client.Ready() {
		t.Fatal("client not ready")
	}

	reply, err := client.API(context.Background(), "status")
	if err != nil {
		t.Fatalf("API: %v", err)
	}
	if reply != "+OK status" {
		t.Fatalf("reply = %q", reply)
	}

	select {
	case cmd := <-srv.gotCmds:
		if cmd != "status" {
			t.Fatalf("server got cmd %q", cmd)
		}
	case <-time.After(time.Second):
		t.Fatal("server saw no api command")
	}

	// A failure reported in the reply body must reach control clients as
	// ok:false.
	cs := &ControlServer{ESL: client}
	r := cs.execute(context.Background(), ControlCommand{ID: "1", Cmd: "hangup", Args: []byte(`{"uuid":"missing"}`)})
	if r.OK || r.Error != "-ERR No such channel!" {
		t.Fatalf("reply to failed command = %+v, want ok:false with the -ERR text", r)
	}
}

func TestESLClientReconnects(t *testing.T) {
	srv := startFakeESL(t)

	client := NewESLClient(srv.addr(), "ClueCon", nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	defer client.Close()
	go client.Run(ctx)

	select {
	case <-srv.gotAuths:
	case <-time.After(3 * time.Second):
		t.Fatal("no auth received")
	}

	// Kill the connection; the client should reconnect and re-auth.
	client.connMu.Lock()
	if client.conn != nil {
		client.conn.Close()
	}
	client.connMu.Unlock()

	select {
	case <-srv.gotAuths:
		// re-authed: reconnect works
	case <-time.After(5 * time.Second):
		t.Fatal("client did not reconnect")
	}
}

func TestESLClientAPIErrorsWhenDisconnected(t *testing.T) {
	client := NewESLClient("127.0.0.1:1", "x", nil) // nothing listening
	defer client.Close()
	_, err := client.API(context.Background(), "status")
	if err == nil {
		t.Fatal("expected error when not connected")
	}
}

func readyESLClient(t *testing.T) *ESLClient {
	t.Helper()
	client := NewESLClient(startFakeESL(t).addr(), "ClueCon", nil)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() { cancel(); client.Close() })
	go client.Run(ctx)
	for deadline := time.Now().Add(3 * time.Second); !client.Ready(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("client not ready")
		}
	}
	return client
}

func TestESLLateReplyIsNotMismatched(t *testing.T) {
	client := readyESLClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := client.API(ctx, "slow"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("slow command err = %v", err)
	}
	// The reply to "slow" arrives first and must not be taken for this one's.
	if got, err := client.API(context.Background(), "next"); err != nil || got != "+OK next" {
		t.Fatalf("API(next) = %q, %v", got, err)
	}
}

func TestESLBgAPI(t *testing.T) {
	client := readyESLClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	start := func(cmd string) <-chan BgResult {
		t.Helper()
		ch, err := client.BgAPI(ctx, cmd)
		if err != nil {
			t.Fatalf("BgAPI(%s): %v", cmd, err)
		}
		return ch
	}
	wait := func(ch <-chan BgResult) BgResult {
		t.Helper()
		select {
		case r := <-ch:
			return r
		case <-ctx.Done():
			t.Fatal("no background result")
			return BgResult{}
		}
	}

	hung := start("hang")
	if r := wait(start("quick")); r.Err != nil || r.Reply != "+OK quick" {
		t.Errorf("quick = %+v", r)
	}
	if r := wait(start("busy")); r.Err == nil || r.Err.Error() != "-ERR USER_BUSY" {
		t.Errorf("busy = %+v", r)
	}
	if got, err := client.API(ctx, "status"); err != nil || got != "+OK status" {
		t.Errorf("API while a job is pending = %q, %v", got, err)
	}
	if _, err := client.BgAPI(ctx, "x\n\napi evil"); err == nil {
		t.Error("command with line breaks accepted")
	}
	// Losing the connection releases everyone still waiting.
	dropped := start("drop")
	for _, ch := range []<-chan BgResult{hung, dropped} {
		if r := wait(ch); !errors.Is(r.Err, ErrESLDisconnected) {
			t.Errorf("result after disconnect = %+v", r)
		}
	}
}
