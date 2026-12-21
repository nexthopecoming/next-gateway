package server_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"go.uber.org/zap"

	"github.com/nexthopecoming/next-gateway/internal/config"
	"github.com/nexthopecoming/next-gateway/internal/gateway"
	"github.com/nexthopecoming/next-gateway/internal/proxy"
	"github.com/nexthopecoming/next-gateway/internal/scheduler"
	"github.com/nexthopecoming/next-gateway/internal/server"
)

func newTestRouter(t *testing.T, ready bool) http.Handler {
	t.Helper()
	cfg := config.Default()
	cfg.App.Debug = false
	p, err := proxy.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.CloseIdleConnections)
	g, err := gateway.New(gateway.Options{MaxConcurrent: 128, MaxBodyBytes: 1 << 20}, scheduler.NewRoundRobin(nil, ""), p)
	if err != nil {
		t.Fatal(err)
	}
	return server.NewRouter(cfg, zap.NewNop(), func() bool { return ready }, g)
}

func TestHealthEndpoints(t *testing.T) {
	r := newTestRouter(t, true)

	for _, path := range []string{"/healthz", "/readyz"} {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		if w.Code != http.StatusOK {
			t.Fatalf("%s 期望 200，实际 %d", path, w.Code)
		}
		if w.Header().Get("X-Request-ID") == "" {
			t.Fatalf("%s 响应缺少 X-Request-ID", path)
		}
	}
}

func TestNotReady(t *testing.T) {
	r := newTestRouter(t, false)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("/readyz 期望 503，实际 %d", w.Code)
	}
}

func TestNotFoundUsesOpenAIErrorShape(t *testing.T) {
	r := newTestRouter(t, true)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/unknown", nil))

	if w.Code != http.StatusNotFound {
		t.Fatalf("期望 404，实际 %d", w.Code)
	}
	if !strings.Contains(w.Body.String(), `"type":"not_found_error"`) {
		t.Fatalf("错误响应不符合 OpenAI 格式: %s", w.Body.String())
	}

	var body struct {
		Error struct {
			Message string `json:"message"`
			Type    string `json:"type"`
			Code    string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatalf("解析错误响应失败: %v", err)
	}
	if body.Error.Code != "not_found" || body.Error.Message == "" {
		t.Fatalf("错误字段不完整: %+v", body.Error)
	}
}
