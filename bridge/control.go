package bridge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/coder/websocket"
)

// ControlCommand is a JSON message from the application to the control
// endpoint.
type ControlCommand struct {
	ID   string          `json:"id"`
	Cmd  string          `json:"cmd"`
	Args json.RawMessage `json:"args"`
}

// ControlReply answers a ControlCommand.
type ControlReply struct {
	ID     string `json:"id"`
	OK     bool   `json:"ok"`
	Result string `json:"result,omitempty"`
	Error  string `json:"error,omitempty"`
	// UUID is the FreeSWITCH call UUID for originate replies, parsed out of
	// the "+OK <uuid>" response.
	UUID string `json:"uuid,omitempty"`
}

// ControlServer exposes call control and the event stream to the external
// application over a single WebSocket.
//
// Commands (args are command-specific):
//
//	{"id":"1","cmd":"originate","args":{"dest":"sofia/gateway/x/18005551212","ext":"9999",
//	  "cid":"15551234567","vars":{"k":"v"},"metadata":"{...}"}}
//	  (originate replies also carry the new call's uuid in the reply's uuid field)
//	{"id":"2","cmd":"hangup","args":{"uuid":"..."}}
//	{"id":"3","cmd":"transfer","args":{"uuid":"...","dest":"1002"}}
//	{"id":"4","cmd":"hold","args":{"uuid":"..."}}   / "unhold"
//	{"id":"5","cmd":"dtmf","args":{"uuid":"...","digits":"1234"}}
//	{"id":"6","cmd":"clear_playback","args":{"uuid":"..."}}
//
// Every command gets a ControlReply with the same id. All bus events (call
// state from ESL, audio.start/end, transcripts) are pushed as bridge.Event
// JSON messages.
type ControlServer struct {
	ESL   ESLAPI
	Bus   *EventBus
	Audio *Server // audio-plane server, for session lookup
	Log   *slog.Logger
}

func (cs *ControlServer) logger() *slog.Logger {
	if cs.Log != nil {
		return cs.Log
	}
	return slog.Default()
}

// ServeHTTP upgrades the connection and runs the control session.
func (cs *ControlServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	conn, err := websocket.Accept(w, r, nil)
	if err != nil {
		cs.logger().Warn("control accept failed", "err", err)
		return
	}
	defer conn.Close(websocket.StatusNormalClosure, "done")

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()

	cs.logger().Info("control client connected", "remote", r.RemoteAddr)

	// Forward bus events until the client goes away.
	if cs.Bus != nil {
		events, unsub := cs.Bus.Subscribe(256)
		defer unsub()
		go func() {
			for ev := range events {
				data, err := json.Marshal(ev)
				if err != nil {
					continue
				}
				wctx, wcancel := context.WithTimeout(ctx, 5*time.Second)
				err = conn.Write(wctx, websocket.MessageText, data)
				wcancel()
				if err != nil {
					return
				}
			}
		}()
	}

	// Also forward raw ESL channel events as call.* bus-independent events
	// when no bus is configured.
	if cs.Bus == nil && cs.ESL != nil {
		go func() {
			for ev := range cs.ESL.Events() {
				e := eslToCallEvent(ev)
				if e == nil {
					continue
				}
				data, _ := json.Marshal(e)
				wctx, wcancel := context.WithTimeout(ctx, 5*time.Second)
				_ = conn.Write(wctx, websocket.MessageText, data)
				wcancel()
			}
		}()
	}

	for {
		_, data, err := conn.Read(ctx)
		if err != nil {
			return
		}
		var cmd ControlCommand
		if err := json.Unmarshal(data, &cmd); err != nil {
			cs.writeReply(ctx, conn, ControlReply{OK: false, Error: "bad command JSON: " + err.Error()})
			continue
		}
		if cmd.Cmd == "originate" {
			// May take as long as the phone rings; keep serving commands.
			go func() { cs.writeReply(ctx, conn, cs.execute(ctx, cmd)) }()
			continue
		}
		cs.writeReply(ctx, conn, cs.execute(ctx, cmd))
	}
}

func (cs *ControlServer) writeReply(ctx context.Context, conn *websocket.Conn, reply ControlReply) {
	data, _ := json.Marshal(reply)
	wctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	_ = conn.Write(wctx, websocket.MessageText, data)
}

// execute maps a control command to ESL (or local audio) operations.
func (cs *ControlServer) execute(ctx context.Context, cmd ControlCommand) ControlReply {
	reply := ControlReply{ID: cmd.ID}

	fail := func(err error) ControlReply {
		reply.OK = false
		reply.Error = err.Error()
		return reply
	}

	var eslCmd string

	switch cmd.Cmd {
	case "originate":
		var args struct {
			Dest     string            `json:"dest"`     // e.g. "sofia/gateway/trunk/18005551212" or "loopback/9999"
			Ext      string            `json:"ext"`      // dialplan extension the called leg lands on; default 9999
			App      string            `json:"app"`      // optional app instead of dialplan (e.g. "park")
			CID      string            `json:"cid"`      // optional caller ID number
			Vars     map[string]string `json:"vars"`     // extra originate channel variables
			Metadata string            `json:"metadata"` // JSON forwarded to the agent via the ws_bridge_metadata channel var
		}
		if err := json.Unmarshal(cmd.Args, &args); err != nil || args.Dest == "" {
			return fail(fmt.Errorf("originate requires args.dest"))
		}
		target := "&" + strings.TrimPrefix(args.App, "&")
		if args.App == "" {
			ext := args.Ext
			if ext == "" {
				ext = "9999"
			}
			target = ext + " XML default"
		}

		// Choose the call's UUID up front so the reply need not wait for an
		// answer. Not possible when dest has several legs ("a,b" or "a|b"):
		// each needs its own UUID, and only FreeSWITCH knows which one wins.
		bg, _ := cs.ESL.(ESLBackgroundAPI)
		uuid := args.Vars["origination_uuid"]
		if bg != nil && uuid == "" && !strings.ContainsAny(args.Dest, ",|") {
			uuid = newUUID()
			withUUID := map[string]string{"origination_uuid": uuid}
			for k, v := range args.Vars {
				withUUID[k] = v
			}
			args.Vars = withUUID
		}
		vars, err := buildOriginateVars(args.CID, args.Vars, args.Metadata)
		if err != nil {
			return fail(err)
		}
		eslCmd = fmt.Sprintf("originate %s%s %s", vars, args.Dest, target)
		if bg != nil {
			result, err := cs.originate(ctx, bg, eslCmd, uuid)
			if err != nil {
				return fail(err)
			}
			reply.OK = true
			reply.Result = result
			reply.UUID = parseOriginateUUID(result)
			return reply
		}

	case "hangup":
		uuid, err := uuidArg(cmd.Args)
		if err != nil {
			return fail(err)
		}
		eslCmd = "uuid_kill " + uuid

	case "transfer":
		var args struct {
			UUID string `json:"uuid"`
			Dest string `json:"dest"`
		}
		if err := json.Unmarshal(cmd.Args, &args); err != nil || args.UUID == "" || args.Dest == "" {
			return fail(fmt.Errorf("transfer requires args.uuid and args.dest"))
		}
		eslCmd = fmt.Sprintf("uuid_transfer %s %s", args.UUID, args.Dest)

	case "hold", "unhold":
		uuid, err := uuidArg(cmd.Args)
		if err != nil {
			return fail(err)
		}
		if cmd.Cmd == "hold" {
			eslCmd = "uuid_hold " + uuid
		} else {
			eslCmd = "uuid_hold off " + uuid
		}

	case "dtmf":
		var args struct {
			UUID   string `json:"uuid"`
			Digits string `json:"digits"`
		}
		if err := json.Unmarshal(cmd.Args, &args); err != nil || args.UUID == "" || args.Digits == "" {
			return fail(fmt.Errorf("dtmf requires args.uuid and args.digits"))
		}
		eslCmd = fmt.Sprintf("uuid_send_dtmf %s %s", args.UUID, args.Digits)

	case "clear_playback":
		uuid, err := uuidArg(cmd.Args)
		if err != nil {
			return fail(err)
		}
		if cs.Audio == nil {
			return fail(fmt.Errorf("no audio server configured"))
		}
		s := cs.Audio.SessionByFSUUID(uuid)
		if s == nil {
			return fail(fmt.Errorf("no active audio session for call %s", uuid))
		}
		if err := s.ClearPlayback(); err != nil {
			return fail(err)
		}
		reply.OK = true
		reply.Result = "playback cleared"
		return reply

	default:
		return fail(fmt.Errorf("unknown command %q", cmd.Cmd))
	}

	if cs.ESL == nil {
		return fail(fmt.Errorf("ESL not configured"))
	}
	result, err := cs.ESL.API(ctx, eslCmd)
	if err != nil {
		return fail(err)
	}
	reply.OK = true
	reply.Result = result
	if cmd.Cmd == "originate" {
		reply.UUID = parseOriginateUUID(result)
	}
	return reply
}

// originateTimeout bounds how long an originate's outcome is tracked. It only
// has to exceed any realistic originate_timeout (FreeSWITCH default 60s).
const originateTimeout = 10 * time.Minute

// originate starts a call in the background. With a known uuid it returns as
// soon as FreeSWITCH accepts the command, and a call that never connects is
// reported as a call.failed event; otherwise it waits for the outcome.
func (cs *ControlServer) originate(ctx context.Context, bg ESLBackgroundAPI, eslCmd, uuid string) (string, error) {
	results, err := bg.BgAPI(ctx, eslCmd)
	if err != nil {
		return "", err
	}
	if uuid == "" {
		select {
		case r := <-results:
			return r.Reply, r.Err
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}

	// Not tied to ctx: other clients still want to hear about the failure
	// if this one disconnects.
	go func() {
		timeout := time.NewTimer(originateTimeout)
		defer timeout.Stop()
		select {
		case r := <-results:
			if r.Err == nil {
				return
			}
			cs.logger().Warn("originate failed", "fs_uuid", uuid, "err", r.Err)
			if cs.Bus != nil && !errors.Is(r.Err, ErrESLDisconnected) {
				cs.Bus.Publish(Event{Name: "call.failed", UUID: uuid, Data: map[string]any{
					"cause": strings.TrimSpace(strings.TrimPrefix(r.Err.Error(), "-ERR")),
				}})
			}
		case <-timeout.C:
		}
	}()
	return "+OK " + uuid, nil
}

// parseOriginateUUID extracts the call UUID from a successful originate
// reply ("+OK <uuid>"). Returns "" otherwise.
func parseOriginateUUID(result string) string {
	fields := strings.Fields(result)
	if len(fields) >= 2 && fields[0] == "+OK" {
		return fields[1]
	}
	return ""
}

// maxMetadataLen is the module's metadata limit (MAX_METADATA_LEN, less the
// terminator); longer JSON would be cut off and unparseable.
const maxMetadataLen = 8191

// buildOriginateVars renders the originate variable block ("{k=v,...}" or
// ""). The caller ID comes first, then user vars in sorted key order, then
// ws_bridge_metadata last so it's easy to spot in logs.
//
// Metadata is percent-encoded, because FreeSWITCH splits and unquotes the
// block several times and would mangle JSON; mod_ws_bridge decodes it.
func buildOriginateVars(cid string, vars map[string]string, metadata string) (string, error) {
	var parts []string
	add := func(k, v string) error {
		q, err := quoteOriginateVar(v)
		if err != nil {
			return fmt.Errorf("originate variable %s: %w", k, err)
		}
		parts = append(parts, k+"="+q)
		return nil
	}
	if cid != "" {
		if err := add("origination_caller_id_number", cid); err != nil {
			return "", err
		}
	}
	keys := make([]string, 0, len(vars))
	for k := range vars {
		if k == "" || strings.ContainsAny(k, " ,='\\{}[]\r\n") {
			return "", fmt.Errorf("invalid originate variable name %q", k)
		}
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if err := add(k, vars[k]); err != nil {
			return "", err
		}
	}
	if metadata != "" {
		var compact bytes.Buffer
		if err := json.Compact(&compact, []byte(metadata)); err != nil {
			return "", fmt.Errorf("originate metadata is not valid JSON: %w", err)
		}
		if compact.Len() > maxMetadataLen {
			return "", fmt.Errorf("originate metadata is %d bytes, max %d", compact.Len(), maxMetadataLen)
		}
		parts = append(parts, "ws_bridge_metadata="+percentEncode(compact.Bytes()))
	}
	if len(parts) == 0 {
		return "", nil
	}
	return "{" + strings.Join(parts, ",") + "}", nil
}

// quoteOriginateVar makes a value safe inside an originate variable block.
// Quotes, backslashes and braces are refused: FreeSWITCH unescapes the block
// a varying number of times, so they cannot be passed through reliably.
func quoteOriginateVar(v string) (string, error) {
	if strings.ContainsAny(v, "'\"\\{}\r\n") {
		return "", errors.New("value must not contain quotes, backslashes, braces or line breaks")
	}
	quoted := strings.ReplaceAll(v, ",", `\,`)
	if strings.Contains(v, " ") {
		quoted = "'" + quoted + "'"
	}
	return quoted, nil
}

// percentEncode escapes everything but RFC 3986 unreserved characters.
func percentEncode(b []byte) string {
	var sb strings.Builder
	for _, c := range b {
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9',
			c == '-', c == '_', c == '.', c == '~':
			sb.WriteByte(c)
		default:
			fmt.Fprintf(&sb, "%%%02X", c)
		}
	}
	return sb.String()
}

func uuidArg(args json.RawMessage) (string, error) {
	var a struct {
		UUID string `json:"uuid"`
	}
	if err := json.Unmarshal(args, &a); err != nil || a.UUID == "" {
		return "", fmt.Errorf("command requires args.uuid")
	}
	return a.UUID, nil
}

// eslToCallEvent maps a raw ESL channel event to a bus Event. Returns nil
// for event types we don't surface.
func eslToCallEvent(ev ESLEvent) *Event {
	var name string
	switch ev.Name {
	case "CHANNEL_CREATE":
		name = "call.create"
	case "CHANNEL_ANSWER":
		name = "call.answer"
	case "CHANNEL_HANGUP", "CHANNEL_HANGUP_COMPLETE":
		name = "call.hangup"
	case "CHANNEL_DESTROY":
		name = "call.destroy"
	case "CHANNEL_BRIDGE":
		name = "call.bridge"
	case "CHANNEL_UNBRIDGE":
		name = "call.unbridge"
	default:
		return nil
	}
	data := map[string]any{
		"caller":      ev.Headers["Caller-Caller-ID-Number"],
		"destination": ev.Headers["Caller-Destination-Number"],
		"direction":   ev.Headers["Call-Direction"],
	}
	if cause := ev.Headers["Hangup-Cause"]; cause != "" {
		data["hangup_cause"] = cause
	}
	return &Event{Name: name, UUID: ev.UUID(), Data: data}
}

// ESLToBus forwards ESL channel events onto the bus as call.* events.
// Run for the life of the ESL client.
func ESLToBus(ctx context.Context, esl ESLAPI, bus *EventBus) {
	for {
		select {
		case <-ctx.Done():
			return
		case ev, ok := <-esl.Events():
			if !ok {
				return
			}
			if e := eslToCallEvent(ev); e != nil {
				bus.Publish(*e)
			}
		}
	}
}
