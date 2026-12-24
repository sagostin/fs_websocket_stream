package pipeline

import (
	"strings"
	"unicode"
	"unicode/utf8"
)

// turn is one entry of the conversation history.
type turn struct {
	role  string
	text  string       // user and system turns
	parts []*replyPart // assistant turns
}

// replyPart is a sentence of a reply that was sent for playback.
type replyPart struct {
	text     string
	mark     string // playback mark that follows it
	bytes    int    // PCM sent
	complete bool   // all of its PCM was sent
	heard    string // text the caller heard: all of it, unless truncated
}

// Rough speaking rate, to place an interruption in a sentence whose full
// duration is unknown because synthesis was cancelled.
const speechCharsPerSec = 15

// truncate limits heard to what fits in the first playedMs of the audio. It
// assumes an even speaking rate and keeps whole words.
func (p *replyPart) truncate(playedMs, sampleRate int) {
	runes := []rune(p.text)
	totalMs := p.bytes * 1000 / (sampleRate * 2)
	if !p.complete {
		totalMs = max(totalMs, len(runes)*1000/speechCharsPerSec)
	}
	if totalMs <= 0 || playedMs <= 0 {
		p.heard = ""
		return
	}
	n := len(runes) * playedMs / totalMs
	if n >= len(runes) {
		return
	}
	if strings.ContainsRune(p.text, ' ') {
		for n > 0 && runes[n] != ' ' {
			n--
		}
	}
	p.heard = strings.TrimSpace(string(runes[:n]))
}

// messages renders the history for the LLM, leaving out replies of which the
// caller heard nothing.
func messages(history []*turn) []Message {
	var out []Message
	for _, t := range history {
		text := t.text
		for _, p := range t.parts {
			if p.heard != "" {
				text = strings.TrimSpace(text + " " + p.heard)
			}
		}
		if text != "" {
			out = append(out, Message{Role: t.role, Content: text})
		}
	}
	return out
}

// Sentences shorter than this are joined to the next one: very short pieces
// sound choppy, and abbreviations ("Dr.", "No. 5") look like sentence ends.
const minSentenceLen = 20

// sentenceSplitter cuts streamed text into sentences.
type sentenceSplitter struct{ buf string }

// add appends text and returns the sentences it completes. One ends at
// sentence punctuation followed by whitespace, or at a line break.
func (sp *sentenceSplitter) add(text string) []string {
	sp.buf += text
	var out []string
	start, length, ended := 0, 0, false
	for i, r := range sp.buf {
		if r == '\n' || (ended && unicode.IsSpace(r)) {
			if length >= minSentenceLen {
				out = append(out, strings.TrimSpace(sp.buf[start:i]))
				start, length = i+utf8.RuneLen(r), 0
			}
			ended = false
			continue
		}
		length++
		switch r {
		case '.', '!', '?', '\u2026':
			ended = true
		case '"', '\'', ')', ']', '\u201d', '\u2019': // closing marks keep it ended
		case '\u3002', '\uff01', '\uff1f': // CJK, not followed by a space
			if end := i + utf8.RuneLen(r); length >= minSentenceLen {
				out = append(out, strings.TrimSpace(sp.buf[start:end]))
				start, length = end, 0
			}
			ended = false
		default:
			ended = false
		}
	}
	sp.buf = sp.buf[start:]
	return out
}

// flush returns the remaining text.
func (sp *sentenceSplitter) flush() string {
	rest := strings.TrimSpace(sp.buf)
	sp.buf = ""
	return rest
}
