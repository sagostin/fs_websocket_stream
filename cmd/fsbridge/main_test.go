package main

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"fs_websocket_stream/bridge"
)

func TestRecordingsRequireToken(t *testing.T) {
	rec, err := bridge.NewRecorder(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	bundle := filepath.Join(rec.Dir, "call-1")
	if err := os.MkdirAll(bundle, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(bundle, "meta.json"), []byte("{}"), 0o644); err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mountRecordings(mux, rec, "secret")

	// DELETE comes last so the authorized requests before it find the bundle.
	for _, tc := range []struct {
		method, path string
		authorized   int
	}{
		{"GET", "/recordings", http.StatusOK},
		{"GET", "/recordings/call-1/meta.json", http.StatusOK},
		{"DELETE", "/recordings/call-1", http.StatusNoContent},
	} {
		req := httptest.NewRequest(tc.method, tc.path, nil)
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, req)
		if w.Code != http.StatusUnauthorized {
			t.Errorf("%s %s without token = %d, want 401", tc.method, tc.path, w.Code)
		}

		req.Header.Set("Authorization", "Bearer secret")
		w = httptest.NewRecorder()
		mux.ServeHTTP(w, req)
		if w.Code != tc.authorized {
			t.Errorf("%s %s with token = %d, want %d", tc.method, tc.path, w.Code, tc.authorized)
		}
	}
}

func TestAgentHandlerWithoutESL(t *testing.T) {
	if h := newAgentHandler("ws://agent/call", nil, nil, slog.Default()); h.ESL != nil {
		t.Fatal("ESL must be a nil interface when no client is configured")
	}
	esl := bridge.NewESLClient("127.0.0.1:1", "x", nil)
	defer esl.Close()
	if h := newAgentHandler("ws://agent/call", esl, nil, slog.Default()); h.ESL == nil {
		t.Fatal("configured ESL client was dropped")
	}
}
