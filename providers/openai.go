package providers

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"fs_websocket_stream/pipeline"
)

// OpenAILLM uses the OpenAI chat completions API.
type OpenAILLM struct {
	APIKey string
	Model  string // default "gpt-4o-mini"
	// BaseURL overrides the API base (for OpenAI-compatible endpoints).
	BaseURL string
	Client  *http.Client
}

func (o OpenAILLM) httpClient() *http.Client {
	if o.Client != nil {
		return o.Client
	}
	return &http.Client{Timeout: 30 * time.Second}
}

type chatRequest struct {
	Model    string             `json:"model"`
	Messages []pipeline.Message `json:"messages"`
	Stream   bool               `json:"stream,omitempty"`
}

type chatResponse struct {
	Choices []struct {
		Message pipeline.Message `json:"message"`
		Delta   pipeline.Message `json:"delta"` // streaming only
	} `json:"choices"`
	Error *struct {
		Message string `json:"message"`
	} `json:"error"`
}

// Respond returns the assistant reply for the conversation.
func (o OpenAILLM) Respond(ctx context.Context, history []pipeline.Message) (string, error) {
	resp, err := o.post(ctx, history, false)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return "", err
	}

	var parsed chatResponse
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return "", fmt.Errorf("openai: bad response: %w", err)
	}
	if parsed.Error != nil {
		return "", fmt.Errorf("openai: %s", parsed.Error.Message)
	}
	if len(parsed.Choices) == 0 {
		return "", pipeline.ErrNoReply
	}
	return parsed.Choices[0].Message.Content, nil
}

// RespondStream implements pipeline.StreamingLLM using server-sent events.
func (o OpenAILLM) RespondStream(ctx context.Context, history []pipeline.Message, onText func(string) error) error {
	resp, err := o.post(ctx, history, true)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		var parsed chatResponse
		if json.Unmarshal(raw, &parsed) == nil && parsed.Error != nil {
			return fmt.Errorf("openai: %s", parsed.Error.Message)
		}
		return fmt.Errorf("openai: HTTP %d: %s", resp.StatusCode, raw)
	}

	got := false
	lines := bufio.NewReader(resp.Body)
	for {
		line, err := lines.ReadString('\n')
		if data, ok := strings.CutPrefix(strings.TrimSpace(line), "data:"); ok {
			data = strings.TrimSpace(data)
			if data == "[DONE]" {
				break
			}
			var chunk chatResponse
			if err := json.Unmarshal([]byte(data), &chunk); err != nil {
				return fmt.Errorf("openai: bad stream event: %w", err)
			}
			if chunk.Error != nil {
				return fmt.Errorf("openai: %s", chunk.Error.Message)
			}
			if len(chunk.Choices) > 0 && chunk.Choices[0].Delta.Content != "" {
				got = true
				if err := onText(chunk.Choices[0].Delta.Content); err != nil {
					return err
				}
			}
		}
		if err == io.EOF {
			break // some compatible servers omit [DONE]
		}
		if err != nil {
			return fmt.Errorf("openai stream: %w", err)
		}
	}
	if !got {
		return pipeline.ErrNoReply
	}
	return nil
}

func (o OpenAILLM) post(ctx context.Context, history []pipeline.Message, stream bool) (*http.Response, error) {
	if o.APIKey == "" {
		return nil, fmt.Errorf("openai: API key required")
	}
	model := o.Model
	if model == "" {
		model = "gpt-4o-mini"
	}
	base := o.BaseURL
	if base == "" {
		base = "https://api.openai.com"
	}
	body, err := json.Marshal(chatRequest{Model: model, Messages: history, Stream: stream})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/v1/chat/completions", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+o.APIKey)

	resp, err := o.httpClient().Do(req)
	if err != nil {
		return nil, fmt.Errorf("openai request: %w", err)
	}
	return resp, nil
}
