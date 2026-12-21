package gateway_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/nexthopecoming/next-gateway/internal/config"
)

// TestLocalDemo runs real loopback HTTP connections without a model or credentials.
func TestLocalDemo(t *testing.T) {
	canceled := make(chan string, 1)
	mock := func(id string, delay time.Duration) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			var input struct {
				Stream bool `json:"stream"`
			}
			if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
				http.Error(w, "bad request", 400)
				return
			}
			select {
			case <-time.After(delay):
			case <-r.Context().Done():
				return
			}
			if !input.Stream {
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprintf(w, `{"choices":[{"message":{"role":"assistant","content":%q}}]}`, id)
				return
			}
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprintf(w, "data: {\"choices\":[{\"delta\":{\"content\":%q}}]}\n\n", id)
			w.(http.Flusher).Flush()
			// Hold the stream open so admission and cancellation have deterministic ordering.
			<-r.Context().Done()
			select {
			case canceled <- id:
			default:
			}
		}
	}
	b := httptest.NewServer(mock("B", 40*time.Millisecond))
	defer b.Close()
	router := setup(t, mock("A", 5*time.Millisecond), func(c *config.Config) {
		c.Gateway.MaxConcurrent = 1
		c.Gateway.RequestTimeout = 5 * time.Second
		c.Gateway.Providers = append(c.Gateway.Providers, config.Provider{Name: "second", Enabled: true, Type: "openai", BaseURL: b.URL + "/v1", Models: []string{"test-model"}})
	})
	gw := httptest.NewServer(router)
	defer gw.Close()
	t.Logf("网关 %s，模拟实例 A / B，网关并发上限 1", gw.URL)
	client := gw.Client()
	client.Timeout = 3 * time.Second
	send := func(ctx context.Context, stream bool) *http.Response {
		t.Helper()
		body := fmt.Sprintf(`{"model":"test-model","messages":[{"role":"user","content":"hello"}],"stream":%t}`, stream)
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, gw.URL+"/v1/chat/completions", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer client-secret")
		req.Header.Set("Content-Type", "application/json")
		res, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	check := func(want string) {
		t.Helper()
		res := send(t.Context(), false)
		defer res.Body.Close()
		data, err := io.ReadAll(res.Body)
		if err != nil || res.StatusCode != 200 || !strings.Contains(string(data), `"content":"`+want+`"`) {
			t.Fatalf("want %s, got %d %s %v", want, res.StatusCode, data, err)
		}
		t.Logf("普通请求 → %s (200)", want)
	}
	for _, id := range []string{"A", "B", "A", "B"} {
		check(id)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	start := time.Now()
	stream := send(ctx, true)
	defer stream.Body.Close()
	reader := bufio.NewReader(stream.Body)
	line, err := reader.ReadString('\n')
	if err != nil || !strings.Contains(line, `"content":"A"`) {
		t.Fatalf("first event: %q %v", line, err)
	}
	t.Logf("SSE 首行耗时 %v，%s", time.Since(start), strings.TrimSpace(line))
	busy := send(t.Context(), false)
	busy.Body.Close()
	if busy.StatusCode != 503 {
		t.Fatalf("want 503, got %d", busy.StatusCode)
	}
	t.Log("长流占满槽位，并发请求被拒绝 (503)")
	cancel()
	select {
	case id := <-canceled:
		t.Logf("实例 %s 收到取消", id)
	case <-time.After(time.Second):
		t.Fatal("上游没有收到取消")
	}
	// Upstream cancellation can precede the gateway handler's deferred release.
	deadline := time.Now().Add(time.Second)
	for {
		res := send(t.Context(), false)
		data, err := io.ReadAll(res.Body)
		res.Body.Close()
		if err == nil && res.StatusCode == 200 && strings.Contains(string(data), `"content":"B"`) {
			break
		}
		if res.StatusCode != 503 || time.Now().After(deadline) {
			t.Fatalf("recovery: %d %s %v", res.StatusCode, data, err)
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Log("槽位恢复，下一次成功请求 → B (200)")
}
