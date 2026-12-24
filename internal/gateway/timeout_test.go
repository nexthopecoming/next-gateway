package gateway_test

import (
	"bufio"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/nexthopecoming/next-gateway/internal/config"
)

// 1. 上游发完 200 和首行后静默卡死：必须在 StreamIdleTimeout(60ms) 内中断并释放槽位，不用苦等 5s 总超时
func TestStreamIdleTimeoutReleasesSlot(t *testing.T) {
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
		c.Gateway.RequestTimeout = 5 * time.Second
		c.Gateway.StreamIdleTimeout = 60 * time.Millisecond
		c.Gateway.Providers[0].MaxConcurrent = 1
	})

	gw := httptest.NewServer(r)
	defer gw.Close()

	start := time.Now()
	req, _ := http.NewRequest(http.MethodPost, gw.URL+"/v1/chat/completions", strings.NewReader(`{"model":"test-model","stream":true}`))
	req.Header.Set("Authorization", "Bearer client-secret")
	res, err := gw.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()

	reader := bufio.NewReader(res.Body)
	line, err := reader.ReadString('\n')
	if err != nil || line != "data: first\n" {
		t.Fatalf("first event: %q %v", line, err)
	}

	// 空 1：继续读完剩余流，应该因为上游读空闲超时很快结束（耗时远小于 5s，例如 < 1s）
	_, _ = io.Copy(io.Discard, reader)
	if elapsed := time.Since(start); elapsed > 1*time.Second {
		t.Fatalf("idle timeout too slow: %v (want < 1s, not 5s total timeout)", elapsed)
	}

	// 空 2：确认上游收到取消（<-ended），并短轮询确认下一条普通请求恢复 200 "ok"
	select {
	case <-ended:
	case <-time.After(time.Second):
		t.Fatal("upstream did not observe idle timeout cancel")
	}

	deadline := time.Now().Add(time.Second)
	for {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, request(`{"model":"test-model"}`, "client-secret"))
		if w.Code == http.StatusOK && w.Body.String() == "ok" {
			break
		}
		if w.Code != http.StatusServiceUnavailable || time.Now().After(deadline) {
			t.Fatalf("slot did not recover: %d %s", w.Code, w.Body.String())
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// 2. 慢客户端写超时：健康长流（总时长 > writeTimeout）正常完成；停读的慢客户端快速被踢并释放槽位
func TestSlowClientWriteTimeoutReleasesSlot(t *testing.T) {
	t.Run("healthy_long_stream", func(t *testing.T) {
		// 上游每 25ms 发 1 块，共 8 块（总耗时 200ms > 80ms 写超时），验证逐块刷新写期限不会误杀正常长流
		r := setup(t, func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "text/event-stream")
			for range 8 {
				_, _ = io.WriteString(w, "data: chunk\n\n")
				w.(http.Flusher).Flush()
				time.Sleep(25 * time.Millisecond)
			}
		}, func(c *config.Config) {
			c.Gateway.RequestTimeout = 5 * time.Second
			c.Gateway.StreamIdleTimeout = 2 * time.Second
			c.Gateway.DownstreamWriteTimeout = 80 * time.Millisecond
		})

		gw := httptest.NewServer(r)
		defer gw.Close()
		req, _ := http.NewRequest(http.MethodPost, gw.URL+"/v1/chat/completions", strings.NewReader(`{"model":"test-model","stream":true}`))
		req.Header.Set("Authorization", "Bearer client-secret")
		res, err := gw.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()

		data, err := io.ReadAll(res.Body)
		// 空 3：断言无报错且完整收到 8 个 "data: chunk"
		if err != nil || strings.Count(string(data), "data: chunk") != 8 {
			t.Fatalf("healthy long stream broken: count=%d err=%v", strings.Count(string(data), "data: chunk"), err)
		}
	})

	t.Run("stalled_client", func(t *testing.T) {
		ended := make(chan struct{})
		bigChunk := "data: " + strings.Repeat("x", 64*1024) + "\n\n"

		r := setup(t, func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			if !strings.Contains(string(body), `"stream":true`) {
				_, _ = io.WriteString(w, "ok")
				return
			}
			w.Header().Set("Content-Type", "text/event-stream")
			flusher := w.(http.Flusher)
			defer close(ended)
			for {
				select {
				case <-r.Context().Done():
					return
				default:
				}
				if _, err := io.WriteString(w, bigChunk); err != nil {
					return
				}
				flusher.Flush()
			}
		}, func(c *config.Config) {
			c.Gateway.RequestTimeout = 5 * time.Second
			c.Gateway.StreamIdleTimeout = 2 * time.Second
			c.Gateway.DownstreamWriteTimeout = 80 * time.Millisecond
			c.Gateway.Providers[0].MaxConcurrent = 1
		})

		gw := httptest.NewServer(r)
		defer gw.Close()

		// 慢客户端只拿到响应头，故意不读 res.Body，把本机 TCP 缓冲塞满
		req, _ := http.NewRequest(http.MethodPost, gw.URL+"/v1/chat/completions", strings.NewReader(`{"model":"test-model","stream":true}`))
		req.Header.Set("Authorization", "Bearer client-secret")
		res, err := gw.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()

		// 空 4：不读 Body 也不关连接，网关应在写超时后主动踢掉慢客户端、掐断上游（1.5s 内远小于 5s）
		select {
		case <-ended:
		case <-time.After(1500 * time.Millisecond):
			t.Fatal("stalled client was not evicted by downstream write timeout")
		}

		// 确认单实例槽位已回收，健康请求立刻 200
		deadline := time.Now().Add(time.Second)
		for {
			w := httptest.NewRecorder()
			r.ServeHTTP(w, request(`{"model":"test-model"}`, "client-secret"))
			if w.Code == http.StatusOK && w.Body.String() == "ok" {
				break
			}
			if w.Code != http.StatusServiceUnavailable || time.Now().After(deadline) {
				t.Fatalf("slot did not recover after slow client eviction: %d %s", w.Code, w.Body.String())
			}
			time.Sleep(5 * time.Millisecond)
		}
	})
}
