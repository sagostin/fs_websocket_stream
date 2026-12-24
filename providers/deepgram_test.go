package providers

import (
	"encoding/json"
	"reflect"
	"testing"

	"fs_websocket_stream/pipeline"
)

func TestDeepgramUtterance(t *testing.T) {
	result := func(text, flags string) string {
		return `{"type":"Results","channel":{"alternatives":[{"transcript":"` + text + `"}]}` + flags + `}`
	}
	const final, end = `,"is_final":true`, `,"is_final":true,"speech_final":true`
	partial := func(s string) pipeline.ASREvent {
		return pipeline.ASREvent{Type: pipeline.EventTranscript, Text: s}
	}
	complete := func(s string) pipeline.ASREvent {
		return pipeline.ASREvent{Type: pipeline.EventTranscript, Text: s, Final: true}
	}
	const utteranceEnd = `{"type":"UtteranceEnd","channel":[0,1],"last_word_end":2.3}`

	for name, tc := range map[string]struct {
		in   []string
		want []pipeline.ASREvent
	}{
		"segments joined into one final": {
			[]string{`{"type":"SpeechStarted","channel":[0,1]}`, result("my card", ""), result("my card number", final), result("is two two", ""), result("is two two", end)},
			[]pipeline.ASREvent{{Type: pipeline.EventSpeechStarted}, partial("my card"), partial("my card number"), partial("my card number is two two"), complete("my card number is two two")},
		},
		"pause reported by an empty segment": {
			[]string{result("hello", final), result("", end), result("", end)},
			[]pipeline.ASREvent{partial("hello"), complete("hello")},
		},
		"utterance end as fallback, not a duplicate": {
			[]string{result("one", final), utteranceEnd, result("two", end), utteranceEnd},
			[]pipeline.ASREvent{partial("one"), complete("one"), complete("two")},
		},
	} {
		var utt deepgramUtterance
		var got []pipeline.ASREvent
		for _, raw := range tc.in {
			var msg deepgramResult
			if err := json.Unmarshal([]byte(raw), &msg); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			if ev, ok := utt.handle(msg); ok {
				got = append(got, ev)
			}
		}
		if !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s:\n got %+v\nwant %+v", name, got, tc.want)
		}
	}
}
