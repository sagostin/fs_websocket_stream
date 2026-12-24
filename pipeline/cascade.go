package pipeline

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"fs_websocket_stream/bridge"
)

// Cascade implements bridge.Handler, wiring ASR -> LLM -> TTS per call with
// barge-in: when the caller starts speaking while a reply is playing, the
// reply is cancelled and the module's playback buffer is flushed.
type Cascade struct {
	// NewASR builds a per-call streaming ASR for the session sample rate.
	NewASR ASRFactory
	// LLM generates replies.
	LLM LLM
	// NewTTS builds a per-call TTS for the session sample rate.
	NewTTS TTSFactory
	// SystemPrompt seeds the conversation history. Optional.
	SystemPrompt string
	// Logger for lifecycle events. Defaults to slog.Default().
	Logger *slog.Logger
	// Bus, when set, receives transcript and speech events per call.
	Bus *bridge.EventBus

	mu sync.Map // *bridge.Session -> *callState
}

type callState struct {
	asr    ASR
	logger *slog.Logger

	mu      sync.Mutex
	history []*turn
	cancel  context.CancelFunc // cancels the reply being generated, if any
	marks   int                // numbers the playback marks

	// Caller-side playback, as reported by the module.
	playing []*replyPart   // sent, not yet known to be heard
	clears  [][]*replyPart // parts cut off by each clear not yet confirmed
	tracked bool           // the module reports playback at all
	settled chan struct{}  // closed when clears empties; nil if nobody waits
}

// OnStart sets up the per-call pipeline.
func (c *Cascade) OnStart(s *bridge.Session) {
	logger := c.Logger
	if logger == nil {
		logger = slog.Default()
	}
	logger = logger.With("id", s.ID())

	asr, err := c.NewASR(s.SampleRate())
	if err != nil {
		logger.Error("ASR init failed", "err", err)
		s.Close()
		return
	}

	st := &callState{asr: asr, logger: logger}
	if c.SystemPrompt != "" {
		st.history = append(st.history, &turn{role: "system", text: c.SystemPrompt})
	}
	c.mu.Store(s, st)

	go c.consumeASR(s, st)
}

// OnAudio feeds uplink audio to the ASR.
func (c *Cascade) OnAudio(s *bridge.Session, pcm []byte) {
	if v, ok := c.mu.Load(s); ok {
		_ = v.(*callState).asr.Write(pcm)
	}
}

// OnText logs metadata/control frames.
func (c *Cascade) OnText(s *bridge.Session, data []byte) {
	if c.Logger != nil {
		c.Logger.Info("session text frame", "id", s.ID(), "data", string(data))
	}
}

// OnEnd tears down the per-call pipeline.
func (c *Cascade) OnEnd(s *bridge.Session, err error) {
	if v, ok := c.mu.LoadAndDelete(s); ok {
		st := v.(*callState)
		st.mu.Lock()
		if st.cancel != nil {
			st.cancel()
		}
		st.mu.Unlock()
		_ = st.asr.Close()
	}
}

// consumeASR processes ASR events for the life of the call.
func (c *Cascade) consumeASR(s *bridge.Session, st *callState) {
	for ev := range st.asr.Events() {
		switch ev.Type {
		case EventSpeechStarted:
			if c.Bus != nil {
				c.Bus.Publish(bridge.Event{Name: "speech.start", UUID: s.FSUUID()})
			}
			c.bargeIn(s, st)
		case EventTranscript:
			if c.Bus != nil && ev.Text != "" {
				c.Bus.Publish(bridge.Event{Name: "transcript", UUID: s.FSUUID(), Data: map[string]any{
					"text": ev.Text, "final": ev.Final,
				}})
			}
			if !ev.Final || ev.Text == "" {
				continue
			}
			st.logger.Info("final transcript", "text", ev.Text)
			ctx, cancel := c.startTurn(s, st, ev.Text)
			go c.respond(ctx, cancel, s, st)
		}
	}
}

// bargeIn cancels any in-flight reply and flushes the module's playback
// buffer. The clear is sent unconditionally: the module may still hold
// buffered audio even after the bridge finished sending a reply.
func (c *Cascade) bargeIn(s *bridge.Session, st *callState) {
	st.mu.Lock()
	defer st.mu.Unlock()
	st.logger.Debug("barge-in: flushing playback")
	st.interrupt(s)
}

// interrupt implements bargeIn. Holding the lock keeps a reply in progress
// from sending another chunk after the clear.
func (st *callState) interrupt(s *bridge.Session) {
	if st.cancel != nil {
		st.cancel()
		st.cancel = nil
	}
	if s.ClearPlayback() == nil {
		st.clears = append(st.clears, st.playing)
		st.playing = nil
	}
}

// OnPlayback records what the caller has heard, so that a reply they
// interrupted is remembered only up to that point.
func (c *Cascade) OnPlayback(s *bridge.Session, ev bridge.PlaybackEvent) {
	v, ok := c.mu.Load(s)
	if !ok {
		return
	}
	st := v.(*callState)
	st.mu.Lock()
	defer st.mu.Unlock()
	st.tracked = true

	switch ev.Event {
	case bridge.PlaybackMark:
		// Events arrive in order, so a mark reached just before a clear took
		// effect belongs to the parts that clear cut off.
		parts := &st.playing
		if len(st.clears) > 0 {
			parts = &st.clears[0]
		}
		for i, p := range *parts {
			if p.mark == ev.Name {
				*parts = (*parts)[i+1:] // heard in full
				break
			}
		}
	case bridge.PlaybackCleared:
		var cut []*replyPart
		if len(st.clears) > 0 {
			cut, st.clears = st.clears[0], st.clears[1:]
		} else { // cleared by someone else, e.g. /control
			cut, st.playing = st.playing, nil
		}
		played := ev.PlayedMs
		for _, p := range cut {
			p.truncate(played, s.SampleRate())
			played = 0
		}
		if len(st.clears) == 0 && st.settled != nil {
			close(st.settled)
			st.settled = nil
		}
	}
}

// clearTimeout bounds how long a reply waits to learn where the previous one
// was interrupted. The module normally answers within a frame or two.
const clearTimeout = 250 * time.Millisecond

// awaitClears waits for outstanding clears to be confirmed.
func (st *callState) awaitClears(ctx context.Context) {
	st.mu.Lock()
	if !st.tracked || len(st.clears) == 0 {
		st.mu.Unlock()
		return
	}
	if st.settled == nil {
		st.settled = make(chan struct{})
	}
	settled := st.settled
	st.mu.Unlock()

	select {
	case <-settled:
	case <-ctx.Done():
	case <-time.After(clearTimeout):
	}
}

// startTurn records what the caller said and supersedes any reply still being
// generated.
func (c *Cascade) startTurn(s *bridge.Session, st *callState, userText string) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.cancel != nil {
		st.interrupt(s)
	}
	st.cancel = cancel
	st.history = append(st.history, &turn{role: "user", text: userText})
	return ctx, cancel
}

// respond runs one LLM -> TTS turn, speaking the reply sentence by sentence
// while the rest is still being generated.
func (c *Cascade) respond(ctx context.Context, cancel context.CancelFunc, s *bridge.Session, st *callState) {
	defer cancel()

	st.awaitClears(ctx)
	st.mu.Lock()
	history := messages(st.history)
	st.mu.Unlock()

	sentences := make(chan string, 64)
	go func() {
		defer close(sentences)
		if err := c.generate(ctx, history, sentences); err != nil && ctx.Err() == nil && !errors.Is(err, ErrNoReply) {
			st.logger.Error("LLM failed", "err", err)
		}
	}()

	var tts TTS
	reply := &turn{role: "assistant"}
	for sentence := range sentences {
		if tts == nil {
			var err error
			if tts, err = c.NewTTS(s.SampleRate()); err != nil {
				st.logger.Error("TTS init failed", "err", err)
				return
			}
		}
		if err := st.speak(ctx, s, tts, reply, sentence); err != nil {
			if ctx.Err() == nil {
				st.logger.Error("TTS failed", "err", err)
			}
			return
		}
	}
	st.mu.Lock()
	if ctx.Err() == nil { // else st.cancel belongs to a newer turn
		st.cancel = nil
	}
	st.mu.Unlock()
}

// generate sends the LLM's reply to out, split into sentences.
func (c *Cascade) generate(ctx context.Context, history []Message, out chan<- string) error {
	send := func(sentences ...string) error {
		for _, sentence := range sentences {
			select {
			case out <- sentence:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}
	var split sentenceSplitter
	onText := func(text string) error { return send(split.add(text)...) }

	var err error
	if llm, ok := c.LLM.(StreamingLLM); ok {
		err = llm.RespondStream(ctx, history, onText)
	} else {
		var reply string
		if reply, err = c.LLM.Respond(ctx, history); err == nil {
			err = onText(reply)
		}
	}
	// Speak what did arrive, even if the stream broke off.
	if rest := split.flush(); rest != "" && ctx.Err() == nil {
		_ = send(rest)
	}
	return err
}

// speak synthesizes one sentence and queues it for playback, followed by a
// mark that tells us when it has been heard.
func (st *callState) speak(ctx context.Context, s *bridge.Session, tts TTS, reply *turn, text string) error {
	chunks, err := tts.Synthesize(ctx, text)
	if err != nil {
		return err
	}
	var part *replyPart
	for chunk := range chunks {
		if len(chunk) == 0 {
			continue
		}
		st.mu.Lock()
		if err := ctx.Err(); err != nil {
			st.mu.Unlock()
			return err // barged in
		}
		if part == nil {
			st.marks++
			part = &replyPart{text: text, heard: text, mark: strconv.Itoa(st.marks)}
			if len(reply.parts) == 0 {
				st.history = append(st.history, reply)
			}
			reply.parts = append(reply.parts, part)
			st.playing = append(st.playing, part)
		}
		part.bytes += len(chunk)
		err := s.SendAudio(chunk)
		st.mu.Unlock()
		if err != nil {
			return err
		}
	}

	st.mu.Lock()
	defer st.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if part == nil {
		return errors.New("no audio returned")
	}
	part.complete = true
	return s.Mark(part.mark)
}
