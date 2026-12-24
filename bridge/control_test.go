package bridge

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// fakeESL implements ESLAPI for control tests.
type fakeESL struct {
	mu      sync.Mutex
	lastCmd string
	reply   string
	err     error
	events  chan ESLEvent
}

func (f *fakeESL) API(ctx context.Context, cmd string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastCmd = cmd
	return f.reply, f.err
}

func (f *fakeESL) last() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.lastCmd
}

func (f *fakeESL) Events() <-chan ESLEvent { return f.events }

func dialControl(t *testing.T, cs *ControlServer) *websocket.Conn {
	t.Helper()
	httpSrv := httptest.NewServer(cs)
	t.Cleanup(httpSrv.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	conn, _, err := websocket.Dial(ctx, "ws"+httpSrv.URL[4:], nil)
	if err != nil {
		t.Fatalf("dial control: %v", err)
	}
	t.Cleanup(func() { conn.Close(websocket.StatusNormalClosure, "") })
	return conn
}

func sendCommand(t *testing.T, conn *websocket.Conn, cmd ControlCommand) ControlReply {
	t.Helper()
	data, _ := json.Marshal(cmd)
	if err := conn.Write(context.Background(), websocket.MessageText, data); err != nil {
		t.Fatalf("write command: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, raw, err := conn.Read(ctx)
	if err != nil {
		t.Fatalf("read reply: %v", err)
	}
	var reply ControlReply
	if err := json.Unmarshal(raw, &reply); err != nil {
		t.Fatalf("reply JSON: %v", err)
	}
	return reply
}

func TestControlCommands(t *testing.T) {
	esl := &fakeESL{reply: "+OK", events: make(chan ESLEvent)}
	cs := &ControlServer{ESL: esl}
	conn := dialControl(t, cs)

	cases := []struct {
		cmd  ControlCommand
		want string
	}{
		{ControlCommand{ID: "1", Cmd: "hangup", Args: json.RawMessage(`{"uuid":"abc"}`)}, "uuid_kill abc"},
		{ControlCommand{ID: "2", Cmd: "transfer", Args: json.RawMessage(`{"uuid":"abc","dest":"1002"}`)}, "uuid_transfer abc 1002"},
		{ControlCommand{ID: "3", Cmd: "hold", Args: json.RawMessage(`{"uuid":"abc"}`)}, "uuid_hold abc"},
		{ControlCommand{ID: "4", Cmd: "unhold", Args: json.RawMessage(`{"uuid":"abc"}`)}, "uuid_hold off abc"},
		{ControlCommand{ID: "5", Cmd: "dtmf", Args: json.RawMessage(`{"uuid":"abc","digits":"123"}`)}, "uuid_send_dtmf abc 123"},
		{ControlCommand{ID: "6", Cmd: "originate", Args: json.RawMessage(`{"dest":"sofia/gateway/twilio/18005551212","ext":"9999","cid":"15551234567"}`)},
			"originate {origination_caller_id_number=15551234567}sofia/gateway/twilio/18005551212 9999 XML default"},
		{ControlCommand{ID: "7", Cmd: "originate", Args: json.RawMessage(`{"dest":"loopback/9999","app":"park"}`)},
			"originate loopback/9999 &park"},
		{ControlCommand{ID: "8", Cmd: "originate", Args: json.RawMessage(
			`{"dest":"sofia/gateway/twilio/18005551212","cid":"15551234567","vars":{"account":"acme","tries":"1"},"metadata":"{\"customer_id\":\"42\"}"}`)},
			`originate {origination_caller_id_number=15551234567,account=acme,tries=1,ws_bridge_metadata=%7B%22customer_id%22%3A%2242%22%7D}sofia/gateway/twilio/18005551212 9999 XML default`},
	}
	for _, tc := range cases {
		reply := sendCommand(t, conn, tc.cmd)
		if !reply.OK {
			t.Fatalf("%s: reply not ok: %s", tc.cmd.Cmd, reply.Error)
		}
		if reply.ID != tc.cmd.ID {
			t.Fatalf("%s: reply id = %q, want %q", tc.cmd.Cmd, reply.ID, tc.cmd.ID)
		}
		if got := esl.last(); got != tc.want {
			t.Errorf("%s: ESL cmd = %q, want %q", tc.cmd.Cmd, got, tc.want)
		}
	}
}

func TestControlOriginateUUIDReply(t *testing.T) {
	esl := &fakeESL{reply: "+OK 7c1c9f2e-dead-beef-0000-1234567890ab", events: make(chan ESLEvent)}
	cs := &ControlServer{ESL: esl}
	conn := dialControl(t, cs)

	reply := sendCommand(t, conn, ControlCommand{
		ID: "o1", Cmd: "originate", Args: json.RawMessage(`{"dest":"loopback/9999"}`),
	})
	if !reply.OK {
		t.Fatalf("originate failed: %s", reply.Error)
	}
	if reply.UUID != "7c1c9f2e-dead-beef-0000-1234567890ab" {
		t.Errorf("reply uuid = %q", reply.UUID)
	}

	// Non-originate replies carry no uuid.
	reply = sendCommand(t, conn, ControlCommand{
		ID: "h1", Cmd: "hangup", Args: json.RawMessage(`{"uuid":"abc"}`),
	})
	if !reply.OK || reply.UUID != "" {
		t.Errorf("hangup reply = %+v", reply)
	}
}

func TestParseOriginateUUID(t *testing.T) {
	if got := parseOriginateUUID("+OK abc-123\n"); got != "abc-123" {
		t.Errorf("parseOriginateUUID ok = %q", got)
	}
	if got := parseOriginateUUID("-ERR NO_ANSWER"); got != "" {
		t.Errorf("parseOriginateUUID err = %q", got)
	}
}

func TestControlCommandErrors(t *testing.T) {
	esl := &fakeESL{err: errors.New("-ERR no reply"), events: make(chan ESLEvent)}
	cs := &ControlServer{ESL: esl}
	conn := dialControl(t, cs)

	// Unknown command.
	reply := sendCommand(t, conn, ControlCommand{ID: "x", Cmd: "bogus"})
	if reply.OK {
		t.Error("bogus command unexpectedly ok")
	}

	// Missing args.
	reply = sendCommand(t, conn, ControlCommand{ID: "y", Cmd: "hangup", Args: json.RawMessage(`{}`)})
	if reply.OK {
		t.Error("hangup without uuid unexpectedly ok")
	}

	// ESL failure surfaces.
	reply = sendCommand(t, conn, ControlCommand{ID: "z", Cmd: "hangup", Args: json.RawMessage(`{"uuid":"abc"}`)})
	if reply.OK || reply.Error == "" {
		t.Errorf("ESL error not surfaced: %+v", reply)
	}
}

func TestControlEventStream(t *testing.T) {
	bus := NewEventBus()
	cs := &ControlServer{Bus: bus}
	conn := dialControl(t, cs)

	// Republish until the server-side subscription is live, then stop.
	// (coder/websocket read errors are permanent, so the client must use a
	// single read with a generous deadline rather than short retry timeouts.)
	done := make(chan struct{})
	defer close(done)
	go func() {
		for {
			select {
			case <-done:
				return
			default:
			}
			bus.Publish(Event{Name: "call.answer", UUID: "abc-123", Data: map[string]any{"caller": "1000"}})
			time.Sleep(50 * time.Millisecond)
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	_, data, err := conn.Read(ctx)
	cancel()
	if err != nil {
		t.Fatalf("no event received: %v", err)
	}
	var ev Event
	if err := json.Unmarshal(data, &ev); err != nil {
		t.Fatalf("event JSON: %v", err)
	}
	if ev.Name != "call.answer" || ev.UUID != "abc-123" {
		t.Errorf("event = %+v", ev)
	}
	if ev.Data["caller"] != "1000" {
		t.Errorf("event data = %+v", ev.Data)
	}
}

func TestESLToCallEventMapping(t *testing.T) {
	ev := ESLEvent{Name: "CHANNEL_ANSWER", Headers: map[string]string{
		"Unique-ID":                 "u1",
		"Caller-Caller-ID-Number":   "1000",
		"Caller-Destination-Number": "9999",
	}}
	e := eslToCallEvent(ev)
	if e == nil || e.Name != "call.answer" || e.UUID != "u1" {
		t.Fatalf("mapping = %+v", e)
	}
	if e.Data["caller"] != "1000" || e.Data["destination"] != "9999" {
		t.Errorf("data = %+v", e.Data)
	}

	if eslToCallEvent(ESLEvent{Name: "SOME_OTHER_EVENT"}) != nil {
		t.Error("unmapped event should return nil")
	}
}

func TestBuildOriginateVars(t *testing.T) {
	got, err := buildOriginateVars("", map[string]string{"name": "Smith, John", "acct": "a,b"}, "{\n \"a\": \"it's }, ok\", \"b\": [1]}")
	if err != nil {
		t.Fatal(err)
	}
	const prefix = `{acct=a\,b,name='Smith\, John',ws_bridge_metadata=`
	if !strings.HasPrefix(got, prefix) {
		t.Fatalf("vars = %s, want prefix %s", got, prefix)
	}
	enc := strings.TrimSuffix(strings.TrimPrefix(got, prefix), "}")
	if strings.ContainsAny(enc, " ,={}'\"\\\n") {
		t.Errorf("encoded metadata has characters FreeSWITCH would split on: %s", enc)
	}
	if dec, err := url.PathUnescape(enc); err != nil || dec != `{"a":"it's }, ok","b":[1]}` {
		t.Errorf("decoded metadata = %q, %v", dec, err)
	}

	for name, f := range map[string]func() (string, error){
		"brace in value":   func() (string, error) { return buildOriginateVars("", map[string]string{"a": "x}y"}, "") },
		"newline in cid":   func() (string, error) { return buildOriginateVars("1\n\napi x", nil, "") },
		"comma in name":    func() (string, error) { return buildOriginateVars("", map[string]string{"a,b": "x"}, "") },
		"invalid metadata": func() (string, error) { return buildOriginateVars("", nil, `{"a":`) },
		"long metadata": func() (string, error) {
			return buildOriginateVars("", nil, `"`+strings.Repeat("x", maxMetadataLen)+`"`)
		},
	} {
		if got, err := f(); err == nil {
			t.Errorf("%s: accepted as %s", name, got)
		}
	}
}

// fakeBgESL adds background commands whose results the test controls.
type fakeBgESL struct {
	fakeESL
	results chan BgResult
}

func (f *fakeBgESL) BgAPI(ctx context.Context, cmd string) (<-chan BgResult, error) {
	_, _ = f.API(ctx, cmd)
	return f.results, nil
}

func TestOriginateRepliesBeforeAnswer(t *testing.T) {
	esl := &fakeBgESL{results: make(chan BgResult, 1)}
	bus := NewEventBus()
	events, unsub := bus.Subscribe(4)
	defer unsub()
	conn := dialControl(t, &ControlServer{ESL: esl, Bus: bus})

	// Nothing has answered, yet the reply names the call.
	reply := sendCommand(t, conn, ControlCommand{ID: "o", Cmd: "originate", Args: json.RawMessage(`{"dest":"sofia/gateway/x/1"}`)})
	if !reply.OK || reply.UUID == "" {
		t.Fatalf("reply = %+v", reply)
	}
	if want := "originate {origination_uuid=" + reply.UUID + "}sofia/gateway/x/1 9999 XML default"; esl.last() != want {
		t.Errorf("ESL cmd = %q, want %q", esl.last(), want)
	}

	esl.results <- BgResult{Err: errors.New("-ERR USER_BUSY")}
	select {
	case ev := <-events:
		if ev.Name != "call.failed" || ev.UUID != reply.UUID || ev.Data["cause"] != "USER_BUSY" {
			t.Errorf("event = %+v", ev)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no call.failed event")
	}
}

func TestOriginateMultiLegDoesNotBlockCommands(t *testing.T) {
	esl := &fakeBgESL{results: make(chan BgResult, 1)}
	esl.reply = "+OK"
	conn := dialControl(t, &ControlServer{ESL: esl})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	data, _ := json.Marshal(ControlCommand{ID: "fork", Cmd: "originate", Args: json.RawMessage(`{"dest":"user/1,user/2"}`)})
	if err := conn.Write(ctx, websocket.MessageText, data); err != nil {
		t.Fatal(err)
	}
	// Still ringing: another command must be answered first.
	if r := sendCommand(t, conn, ControlCommand{ID: "h", Cmd: "hangup", Args: json.RawMessage(`{"uuid":"abc"}`)}); r.ID != "h" || !r.OK {
		t.Fatalf("reply while ringing = %+v, want hangup's", r)
	}
	esl.results <- BgResult{Reply: "+OK winner"}
	_, data, err := conn.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var r ControlReply
	if json.Unmarshal(data, &r) != nil || r.ID != "fork" || r.UUID != "winner" {
		t.Fatalf("originate reply = %s", data)
	}
}
