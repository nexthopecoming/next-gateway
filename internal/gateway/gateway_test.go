package gateway_test

import (
	"bufio"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/nexthopecoming/next-gateway/internal/config"
	"github.com/nexthopecoming/next-gateway/internal/gateway"
	"github.com/nexthopecoming/next-gateway/internal/proxy"
	"github.com/nexthopecoming/next-gateway/internal/scheduler"
	"github.com/nexthopecoming/next-gateway/internal/server"
	"go.uber.org/zap"
)

func setup(t *testing.T, handler http.HandlerFunc, change func(*config.Config)) http.Handler {
	t.Helper()
	up := httptest.NewServer(handler)
	t.Cleanup(up.Close)
	cfg := config.Default()
	cfg.Gateway.APIKeys = []string{"client-secret"}
	cfg.Gateway.Providers = []config.Provider{{Name: "test", Type: "openai", Enabled: true, BaseURL: up.URL + "/v1", APIKey: "provider-secret", Models: []string{"test-model"}}}
	if change != nil {
		change(cfg)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}

	var endpoints []scheduler.Endpoint
	for _, p := range cfg.Gateway.Providers {
		if !p.Enabled {
			continue
		}
		timeout := p.Timeout
		if timeout == 0 {
			timeout = cfg.Gateway.RequestTimeout
		}
		endpoints = append(endpoints, scheduler.Endpoint{ID: p.Name, Models: p.Models, MaxConcurrent: p.MaxConcurrent, Target: scheduler.TargetSpec{
			BaseURL:                p.BaseURL,
			APIKey:                 p.APIKey,
			Headers:                p.Headers,
			Timeout:                timeout,
			StreamIdleTimeout:      cfg.Gateway.StreamIdleTimeout,
			DownstreamWriteTimeout: cfg.Gateway.DownstreamWriteTimeout,
		}})
	}
	forwarder, err := proxy.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(forwarder.CloseIdleConnections)
	var selector gateway.Selector
	switch cfg.Gateway.Scheduler {
	case config.SchedulerP2C:
		selector = scheduler.NewP2C(endpoints, cfg.Gateway.DefaultProvider)
	case config.SchedulerConsistentHash:
		selector = scheduler.NewConsistentHash(endpoints, cfg.Gateway.DefaultProvider)
	default:
		selector = scheduler.NewRoundRobin(endpoints, cfg.Gateway.DefaultProvider)
	}
	g, err := gateway.New(
		selector,
		forwarder,
		gateway.WithAPIKeys(cfg.Gateway.APIKeys),
		gateway.WithMaxConcurrent(cfg.Gateway.MaxConcurrent),
		gateway.WithMaxBodyBytes(cfg.Gateway.MaxBodyBytes),
	)
	if err != nil {
		t.Fatal(err)
	}
	return server.NewRouter(cfg, zap.NewNop(), func() bool { return true }, g)
}

func request(body, key string) *http.Request {
	r := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(body))
	if key != "" {
		r.Header.Set("Authorization", "Bearer "+key)
	}
	return r
}

func TestForwardAndValidation(t *testing.T) {
	payload := `{"model":"test-model","messages":[{"role":"user","content":"hi"}],"custom":{"x":1}}`
	r := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" || r.Header.Get("Authorization") != "Bearer provider-secret" || r.Header.Get("Cookie") != "" {
			t.Errorf("unexpected upstream request")
		}
		b, _ := io.ReadAll(r.Body)
		if string(b) != payload {
			t.Errorf("payload changed: %s", b)
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Set-Cookie", "secret=1")
		_, _ = io.WriteString(w, `{"choices":[]}`)
	}, nil)
	for _, tt := range []struct {
		body, key string
		status    int
	}{
		{payload, "", 401}, {payload, "wrong", 401}, {`{`, "client-secret", 400}, {`{}`, "client-secret", 400},
		{`{"model":"unknown"}`, "client-secret", 404}, {payload, "client-secret", 200},
	} {
		w := httptest.NewRecorder()
		req := request(tt.body, tt.key)
		req.Header.Set("Cookie", "client=1")
		r.ServeHTTP(w, req)
		if w.Code != tt.status {
			t.Fatalf("want %d got %d: %s", tt.status, w.Code, w.Body.String())
		}
		if w.Header().Get("Set-Cookie") != "" {
			t.Fatal("provider cookie leaked")
		}
	}
}

func TestBodyLimitAndTimeout(t *testing.T) {
	r := setup(t, func(w http.ResponseWriter, r *http.Request) { _, _ = io.Copy(io.Discard, r.Body); <-r.Context().Done() }, func(c *config.Config) {
		c.Gateway.MaxBodyBytes = 64
		c.Gateway.RequestTimeout = 20 * time.Millisecond
	})
	for _, tt := range []struct {
		body   string
		status int
	}{
		{strings.Repeat("x", 65), 413}, {`{"model":"test-model"}`, 504},
	} {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, request(tt.body, "client-secret"))
		if w.Code != tt.status {
			t.Fatalf("want %d got %d", tt.status, w.Code)
		}
	}
}

func TestStreamingCancellationAndOverload(t *testing.T) {
	ended := make(chan struct{})
	r := setup(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: first\n\n")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
		close(ended)
	}, func(c *config.Config) { c.Gateway.MaxConcurrent = 1 })
	downstream := httptest.NewServer(r)
	defer downstream.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "POST", downstream.URL+"/v1/chat/completions", strings.NewReader(`{"model":"test-model","stream":true}`))
	req.Header.Set("Authorization", "Bearer client-secret")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	line, err := bufio.NewReader(res.Body).ReadString('\n')
	if err != nil || line != "data: first\n" {
		t.Fatalf("first event not flushed: %q %v", line, err)
	}
	w := httptest.NewRecorder()
	r.ServeHTTP(w, request(`{"model":"test-model"}`, "client-secret"))
	if w.Code != 503 || w.Header().Get("Retry-After") != "1" {
		t.Fatalf("expected bounded admission: %d", w.Code)
	}
	cancel()
	select {
	case <-ended:
	case <-time.After(time.Second):
		t.Fatal("upstream did not observe cancellation")
	}
}

func TestUpstreamErrorStatus(t *testing.T) {
	r := setup(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "5")
		w.WriteHeader(429)
		_, _ = io.WriteString(w, `{"error":{"message":"busy"}}`)
	}, nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, request(`{"model":"test-model"}`, "client-secret"))
	if w.Code != 429 || w.Header().Get("Retry-After") != "5" {
		t.Fatalf("upstream status lost: %d", w.Code)
	}
}

func TestMultipleEndpointsAndDefault(t *testing.T) {
	second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		_, _ = io.WriteString(w, "second")
	}))
	defer second.Close()
	r := setup(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		_, _ = io.WriteString(w, "first")
	}, func(c *config.Config) {
		c.Gateway.Providers = append(c.Gateway.Providers, config.Provider{Name: "second", Type: "openai", Enabled: true, BaseURL: second.URL, Models: []string{"test-model"}})
		c.Gateway.DefaultProvider = "second"
	})
	for _, tt := range []struct{ model, want string }{{"test-model", "first"}, {"test-model", "second"}, {"test-model", "first"}, {"unknown", "second"}} {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, request(`{"model":"`+tt.model+`"}`, "client-secret"))
		if w.Code != 200 || w.Body.String() != tt.want {
			t.Fatalf("got %d %q want %q", w.Code, w.Body.String(), tt.want)
		}
	}
}

func TestP2CEndpointFullReturns503AndRecovers(t *testing.T) {
	ended := make(chan struct{})

	r := setup(t, func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)

		if !strings.Contains(string(body), `"stream":true`) {
			_, _ = io.WriteString(w, "ok")
			return
		}

		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: first\n\n")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
		close(ended)
	}, func(c *config.Config) {
		// 空 1：全局并发设大（如 10），策略切到 P2C，单实例 MaxConcurrent 设为 1
		c.Gateway.MaxConcurrent = 10
		c.Gateway.Scheduler = "p2c"
		c.Gateway.Providers[0].MaxConcurrent = 1
	})

	downstream := httptest.NewServer(r)
	defer downstream.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, downstream.URL+"/v1/chat/completions", strings.NewReader(`{"model":"test-model","stream":true}`))
	req.Header.Set("Authorization", "Bearer client-secret")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()

	line, err := bufio.NewReader(res.Body).ReadString('\n')
	if err != nil || line != "data: first\n" {
		t.Fatalf("first event not flushed: %q %v", line, err)
	}

	// Step 2：此时单实例满载（1/1），但全局还有 9 个空槽 → 发第 2 条请求必须返回 503
	w := httptest.NewRecorder()
	r.ServeHTTP(w, request(`{"model":"test-model"}`, "client-secret"))
	if w.Code != 503 || w.Header().Get("Retry-After") != "1" {
		t.Fatalf("expected 503 when endpoint full, got %d %s", w.Code, w.Body.String())
	}

	// Step 3：取消第 1 条 SSE，等待上游观察到取消
	cancel() // 调用 cancel()
	select {
	case <-ended:
	case <-time.After(time.Second):
		t.Fatal("upstream did not observe cancellation")
	}

	// Step 4：等待网关 defer lease.Release() 完成后，第 3 条请求恢复 200
	deadline := time.Now().Add(time.Second)
	for {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, request(`{"model":"test-model"}`, "client-secret"))
		if w.Code == 200 && w.Body.String() == "ok" {
			break
		}
		if w.Code != http.StatusServiceUnavailable || time.Now().After(deadline) {
			t.Fatalf("expected recovery to 200, got %d %s", w.Code, w.Body.String())
		}
		time.Sleep(5 * time.Millisecond)
	}

}
