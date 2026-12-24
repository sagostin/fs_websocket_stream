// Package bridge implements the server side of the mod_ws_bridge wire
// protocol: a WebSocket audio bridge between FreeSWITCH and an AI pipeline.
//
// Wire protocol (per connection, one call):
//
//	FreeSWITCH module -> bridge:
//	  - optional JSON text frame first (call metadata, any shape)
//	  - binary frames: raw L16 PCM (16-bit signed LE) at the negotiated
//	    sample rate, typically 20ms chunks
//	  - JSON text frames with type "ws_bridge.playback": PlaybackEvent
//	bridge -> FreeSWITCH module:
//	  - binary frames: raw L16 PCM to play to the caller (downlink)
//	  - JSON text frames: ControlMessage (clear/mark/error)
//
// The sample rate and mix type are conveyed as query parameters on the
// WebSocket URL (e.g. ws://host:8080/stream?rate=16000&mix=mono) since the
// module passes the URL through verbatim.
package bridge

import "encoding/json"

// Message types used in ControlMessage.Type.
const (
	// ControlClear instructs the module to immediately flush its playback
	// buffer (barge-in). Any queued downlink audio is discarded.
	ControlClear = "clear"
	// ControlMark marks the current end of the playback audio. The module
	// reports a PlaybackMark event once the caller has heard up to it.
	ControlMark = "mark"
	// ControlError reports an error to the module (surfaced as a
	// mod_ws_bridge::error event).
	ControlError = "error"
)

// ControlMessage is a JSON text frame sent from the bridge to the module.
type ControlMessage struct {
	Type    string `json:"type"`
	Name    string `json:"name,omitempty"`
	Message string `json:"message,omitempty"`
}

// playbackType is the frame type of a PlaybackEvent, distinctive so that call
// metadata is not mistaken for one.
const playbackType = "ws_bridge.playback"

// Values of PlaybackEvent.Event.
const (
	// PlaybackMark: the caller heard everything sent before Session.Mark.
	PlaybackMark = "mark"
	// PlaybackCompleted: the playback buffer ran empty. This also happens
	// between chunks that arrive slowly; use a mark to detect the end of a
	// particular reply.
	PlaybackCompleted = "completed"
	// PlaybackCleared: a clear took effect. Marks not yet reached are
	// discarded and will not be reported.
	PlaybackCleared = "cleared"
)

// PlaybackEvent reports what the module has played to the caller.
type PlaybackEvent struct {
	Event string `json:"event"`
	Name  string `json:"name,omitempty"` // mark name
	// PlayedMs is the audio played since the previous mark or clear.
	PlayedMs int `json:"played_ms"`
	// TotalPlayedMs is the audio played since the stream started.
	TotalPlayedMs int `json:"total_played_ms"`
}

// parsePlaybackEvent reports whether a text frame is a PlaybackEvent.
func parsePlaybackEvent(data []byte) (PlaybackEvent, bool) {
	var msg struct {
		Type string `json:"type"`
		PlaybackEvent
	}
	if json.Unmarshal(data, &msg) != nil || msg.Type != playbackType {
		return PlaybackEvent{}, false
	}
	return msg.PlaybackEvent, true
}

// Marshal serializes the control message to a JSON text frame payload.
func (m ControlMessage) Marshal() []byte {
	b, _ := json.Marshal(m)
	return b
}
