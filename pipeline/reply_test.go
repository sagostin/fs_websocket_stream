package pipeline

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"fs_websocket_stream/bridge"
	"github.com/coder/websocket"
)

func TestSentenceSplitter(t *testing.T) {
	text := "Hi. I checked with Dr. Smith today. It costs 3.50 dollars!  \"Is that okay?\" Let me know"
	want := []string{"Hi. I checked with Dr.", "Smith today. It costs 3.50 dollars!", "\"Is that okay?\" Let me know"}
	for _, size := range []int{1, 3, len(text)} { // however the text is chunked
		var sp sentenceSplitter
		var got []string
		for i := 0; i < len(text); i += size {
			got = append(got, sp.add(text[i:min(i+size, len(text))])...)
		}
		got = append(got, sp.flush())
		if !reflect.DeepEqual(got, want) {
			t.Errorf("chunks of %d: %q", size, got)
		}
	}
}

func TestTruncateReplyPart(t *testing.T) {
	const text = "one two three four" // 18 characters
	for _, tc := range []struct {
		playedMs int
		complete bool
		want     string
	}{
		{0, true, ""},
		{100, true, ""},
		{1000, true, "one two"}, // half way, inside "three"
		{2000, true, text},
		{9000, true, text},
		{600, false, "one two"}, // cancelled after 2s of audio: at least that long
	} {
		p := &replyPart{text: text, heard: text, bytes: 2000 * 32, complete: tc.complete}
		if tc.want == "one two" && !tc.complete {
			p.bytes = 100 * 32 // only 100ms sent; length estimated from the text
		}
		p.truncate(tc.playedMs, 16000)
		if p.heard != tc.want {
			t.Errorf("played %dms complete=%v: heard %q, want %q", tc.playedMs, tc.complete, p.heard, tc.want)
		}
	}
}

// scriptASR emits the events a test sends it.
type scriptASR chan ASREvent

func (a scriptASR) Write([]byte) error      { return nil }
func (a scriptASR) Events() <-chan ASREvent { return a }
func (a scriptASR) Close() error            { return nil }

// scriptLLM streams replies piece by piece and records the history it is
// given. Closing release lets the pieces after the first through.
type scriptLLM struct {
	pieces    []string
	release   chan struct{}
	histories chan []Message
}

func (l *scriptLLM) Respond(context.Context, []Message) (string, error) {
	return "", fmt.Errorf("Respond called on a streaming LLM")
}

func (l *scriptLLM) RespondStream(ctx context.Context, history []Message, onText func(string) error) error {
	l.histories <- history
	for i, piece := range l.pieces {
		if i > 0 {
			select {
			case <-l.release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if err := onText(piece); err != nil {
			return err
		}
	}
	return nil
}

func TestCascadeStreamsAndRemembersOnlyWhatWasHeard(t *testing.T) {
	asr := make(scriptASR, 8)
	llm := &scriptLLM{
		pieces:    []string{"The first sentence is here. ", "The second sentence is here. The third sentence is here."},
		release:   make(chan struct{}),
		histories: make(chan []Message, 4),
	}
	cascade := &Cascade{
		NewASR: func(int) (ASR, error) { return asr, nil },
		LLM:    llm,
		NewTTS: MockTTSFactory(1000),
	}
	httpSrv := httptest.NewServer(bridge.NewServer(cascade, nil).HTTPHandler())
	defer httpSrv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(httpSrv.URL, "http")+"/stream?rate=16000", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()

	// Stand in for the module: read until a control frame, return its fields.
	next := func(wantType string) string {
		t.Helper()
		for {
			mt, data, err := conn.Read(ctx)
			if err != nil {
				t.Fatalf("waiting for %s: %v", wantType, err)
			}
			if mt == websocket.MessageBinary {
				continue
			}
			var msg bridge.ControlMessage
			_ = json.Unmarshal(data, &msg)
			if msg.Type != wantType {
				t.Fatalf("got %s, want %s", data, wantType)
			}
			return msg.Name
		}
	}
	report := func(event, name string, played int) {
		t.Helper()
		frame := fmt.Sprintf(`{"type":"ws_bridge.playback","event":%q,"name":%q,"played_ms":%d}`, event, name, played)
		if err := conn.Write(ctx, websocket.MessageText, []byte(frame)); err != nil {
			t.Fatal(err)
		}
	}

	asr <- ASREvent{Type: EventTranscript, Text: "hello", Final: true}
	<-llm.histories
	first := next(bridge.ControlMark) // spoken while the LLM is still generating
	close(llm.release)
	next(bridge.ControlMark)
	next(bridge.ControlMark)

	// The caller hears the first sentence and half of the second, then talks.
	// The reports arrive only after their next words were transcribed.
	report("mark", first, 1000)
	report("completed", "", 0)
	time.Sleep(20 * time.Millisecond)
	asr <- ASREvent{Type: EventSpeechStarted}
	next(bridge.ControlClear)
	asr <- ASREvent{Type: EventTranscript, Text: "wait", Final: true}
	time.Sleep(50 * time.Millisecond)
	report("cleared", "", 500)

	want := []Message{
		{Role: "user", Content: "hello"},
		{Role: "assistant", Content: "The first sentence is here. The second"},
		{Role: "user", Content: "wait"},
	}
	select {
	case got := <-llm.histories:
		if !reflect.DeepEqual(got, want) {
			t.Errorf("history = %q\nwant      %q", got, want)
		}
	case <-ctx.Done():
		t.Fatal("no second turn")
	}
}
