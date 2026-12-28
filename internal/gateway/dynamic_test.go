package gateway_test

import (
	"bufio"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.uber.org/zap"

	"github.com/nexthopecoming/next-gateway/internal/config"
	"github.com/nexthopecoming/next-gateway/internal/gateway"
	"github.com/nexthopecoming/next-gateway/internal/proxy"
	"github.com/nexthopecoming/next-gateway/internal/scheduler"
	"github.com/nexthopecoming/next-gateway/internal/server"
)

// TestDynamicHotSwapKeepsLiveSSEAndIsolatesGeneration 端到端验证不停机热换代：
// 1. 客户端保持 ep-1 (gen=1, v1, limit=1) 的 SSE 长流不中断，期间 v1 满载新请求返 503；
// 2. 运行期热更新 ep-1 到 gen=2 (v2, limit=1)，新请求立刻路由到 v2；
// 3. 在 v2 占满 (1/1) 时，v1 的老 SSE 长流正常吐完并释放 gen=1 租约，绝不能误扣 v2(gen=2) 的并发槽；
// 4. v2 释放后恢复 200，最后热移除全部实例立刻返回 404。
func TestDynamicHotSwapKeepsLiveSSEAndIsolatesGeneration(t *testing.T) {
	v1Release := make(chan struct{})
	v1Done := make(chan struct{})
	upV1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(v1Done)
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"from-v1\"}}]}\n\n")
		w.(http.Flusher).Flush()

		select {
		case <-v1Release:
			_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"v1-tail\"}}]}\n\n")
			_, _ = io.WriteString(w, "data: [DONE]\n\n")
			w.(http.Flusher).Flush()
		case <-r.Context().Done():
		}
	}))
	defer upV1.Close()

	v2Entered := make(chan struct{})
	v2Release := make(chan struct{})
	upV2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if strings.Contains(string(body), `"hold":true`) {
			close(v2Entered)
			select {
			case <-v2Release:
			case <-r.Context().Done():
				return
			}
		}
		_, _ = io.WriteString(w, "from-v2")
	}))
	defer upV2.Close()

	epSpec := func(gen uint64, baseURL string) scheduler.Endpoint {
		return scheduler.Endpoint{
			ID:            "ep-1",
			Generation:    gen,
			Models:        []string{"demo-model"},
			MaxConcurrent: 1,
			Status:        scheduler.StatusReady,
			Target: scheduler.TargetSpec{
				BaseURL:                baseURL + "/v1",
				Timeout:                5 * time.Second,
				StreamIdleTimeout:      2 * time.Second,
				DownstreamWriteTimeout: 2 * time.Second,
			},
		}
	}

	reg, err := scheduler.NewRegistry(
		scheduler.StrategyP2C,
		[]scheduler.Endpoint{epSpec(1, upV1.URL)},
		scheduler.WithValidator(func(ep scheduler.Endpoint) error {
			return proxy.ValidateTarget(proxy.Target{
				ID:                     ep.ID,
				BaseURL:                ep.Target.BaseURL,
				APIKey:                 ep.Target.APIKey,
				Headers:                ep.Target.Headers,
				Timeout:                ep.Target.Timeout,
				StreamIdleTimeout:      ep.Target.StreamIdleTimeout,
				DownstreamWriteTimeout: ep.Target.DownstreamWriteTimeout,
			})
		}),
	)
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}

	forwarder, err := proxy.New()
	if err != nil {
		t.Fatalf("new proxy: %v", err)
	}
	defer forwarder.CloseIdleConnections()

	cfg := config.Default()
	cfg.Gateway.APIKeys = []string{"client-secret"}
	g, err := gateway.New(
		reg,
		forwarder,
		gateway.WithAPIKeys(cfg.Gateway.APIKeys),
		gateway.WithMaxConcurrent(16),
		gateway.WithMaxBodyBytes(cfg.Gateway.MaxBodyBytes),
	)
	if err != nil {
		t.Fatalf("new gateway: %v", err)
	}

	router := server.NewRouter(cfg, zap.NewNop(), func() bool { return true }, g)
	gw := httptest.NewServer(router)
	defer gw.Close()

	// 1. 建立第 1 代 SSE 长流并读取首段，占满 ep-1 (gen=1, limit=1)
	sseReq, _ := http.NewRequest(http.MethodPost, gw.URL+"/v1/chat/completions", strings.NewReader(`{"model":"demo-model","stream":true}`))
	sseReq.Header.Set("Authorization", "Bearer client-secret")
	sseRes, err := gw.Client().Do(sseReq)
	if err != nil {
		t.Fatalf("open gen1 sse: %v", err)
	}
	defer sseRes.Body.Close()

	reader := bufio.NewReader(sseRes.Body)
	firstLine, err := reader.ReadString('\n')
	if err != nil || !strings.Contains(firstLine, "from-v1") {
		t.Fatalf("unexpected first SSE line: %q err=%v", firstLine, err)
	}

	// 此时 gen=1 已满载（1/1），新请求必须返 503
	busyRec := httptest.NewRecorder()
	router.ServeHTTP(busyRec, request(`{"model":"demo-model"}`, "client-secret"))
	if busyRec.Code != http.StatusServiceUnavailable {
		t.Fatalf("gen1 full want 503, got %d", busyRec.Code)
	}

	// 2. 不重启网关，热更新 ep-1 到第 2 代（指向 upV2，limit=1）
	if err := reg.Update([]scheduler.Endpoint{epSpec(2, upV2.URL)}); err != nil {
		t.Fatalf("hot swap to gen2 failed: %v", err)
	}

	// 3. 发起一条占住 gen=2 槽位的请求，确认新流量立刻切到了 v2
	v2Result := make(chan string, 1)
	v2Err := make(chan error, 1)
	go func() {
		req, _ := http.NewRequest(http.MethodPost, gw.URL+"/v1/chat/completions", strings.NewReader(`{"model":"demo-model","hold":true}`))
		req.Header.Set("Authorization", "Bearer client-secret")
		res, err := gw.Client().Do(req)
		if err != nil {
			v2Err <- err
			return
		}
		defer res.Body.Close()
		b, _ := io.ReadAll(res.Body)
		v2Result <- string(b)
	}()

	select {
	case <-v2Entered:
	case err := <-v2Err:
		t.Fatalf("gen2 request failed: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("gen2 request did not reach upV2 after hot swap")
	}

	// 4. 放行老 SSE（gen=1），确认旧长流完整吐完尾包且正常释放 gen=1 租约
	close(v1Release)
	rest, err := io.ReadAll(reader)
	if err != nil || !strings.Contains(string(rest), "v1-tail") || !strings.Contains(string(rest), "[DONE]") {
		t.Fatalf("gen1 live SSE broken during hot swap: %q err=%v", string(rest), err)
	}
	<-v1Done
	time.Sleep(20 * time.Millisecond) // 给 gen=1 handler 执行完 defer lease.Release() 的时间

	// 关键验证：v2 仍在处理中（1/1），gen=1 释放绝不能误扣 gen=2 的槽位，因此必须依然返 503
	stillFull := httptest.NewRecorder()
	router.ServeHTTP(stillFull, request(`{"model":"demo-model"}`, "client-secret"))
	if stillFull.Code != http.StatusServiceUnavailable {
		t.Fatalf("gen1 release corrupted gen2 inflight: want 503, got %d %s", stillFull.Code, stillFull.Body.String())
	}

	// 5. 放行 v2 请求并等待槽位回收，确认下一条请求恢复 200 "from-v2"
	close(v2Release)
	select {
	case got := <-v2Result:
		if got != "from-v2" {
			t.Fatalf("gen2 body = %q, want from-v2", got)
		}
	case err := <-v2Err:
		t.Fatalf("gen2 request err: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for gen2 response")
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		w := httptest.NewRecorder()
		router.ServeHTTP(w, request(`{"model":"demo-model"}`, "client-secret"))
		if w.Code == http.StatusOK && w.Body.String() == "from-v2" {
			break
		}
		if w.Code != http.StatusServiceUnavailable || time.Now().After(deadline) {
			t.Fatalf("gen2 slot did not recover: %d %s", w.Code, w.Body.String())
		}
		time.Sleep(5 * time.Millisecond)
	}

	// 6. 热下线全部实例 → 立刻返 404
	if err := reg.Update(nil); err != nil {
		t.Fatalf("remove all endpoints: %v", err)
	}
	gone := httptest.NewRecorder()
	router.ServeHTTP(gone, request(`{"model":"demo-model"}`, "client-secret"))
	if gone.Code != http.StatusNotFound {
		t.Fatalf("after removing all endpoints want 404, got %d", gone.Code)
	}
}
