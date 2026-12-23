// Package proxy owns upstream HTTP transports and protocol forwarding.
package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

const streamBufferSize = 32 * 1024

// 复用固定 32KiB 数组指针，减少高频流式转发的 GC 压力
var bufferPool = sync.Pool{
	New: func() any {
		return new([streamBufferSize]byte)
	},
}

// Target contains static transport settings for one addressable inference endpoint.
type Target struct {
	ID      string
	BaseURL string
	APIKey  string
	Headers map[string]string
	Timeout time.Duration
}

type upstream struct {
	endpointURL string
	apiKey      string
	headers     map[string]string
	timeout     time.Duration
}

// Proxy shares one connection pool across all targets. It is safe for concurrent use.
type Proxy struct {
	transport *http.Transport
	upstreams map[string]upstream
}

func New(targets []Target) (*Proxy, error) {
	// URL ID Timeout 去重校验逻辑
	parsed := make(map[string]*url.URL, len(targets))
	for _, p := range targets {
		u, err := url.Parse(p.BaseURL)
		if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			return nil, fmt.Errorf("invalid base URL for endpoint %q", p.ID)
		}
		if p.ID == "" || p.Timeout <= 0 {
			return nil, fmt.Errorf("invalid ID or timeout for endpoint %q", p.ID)
		}
		if _, ok := parsed[p.ID]; ok {
			return nil, fmt.Errorf("duplicate endpoint %q", p.ID)
		}
		parsed[p.ID] = u
	}

	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConns = 256
	transport.MaxIdleConnsPerHost = 64
	transport.ResponseHeaderTimeout = 30 * time.Second
	result := &Proxy{transport: transport, upstreams: make(map[string]upstream, len(targets))}

	for _, p := range targets {
		result.upstreams[p.ID] = upstream{
			endpointURL: strings.TrimRight(p.BaseURL, "/") + "/chat/completions",
			apiKey:      p.APIKey,
			headers:     maps.Clone(p.Headers), // 保证 u.headers 运行期永远只读、天然并发安全
			timeout:     p.Timeout,
		}
	}
	return result, nil
}

// Forward retains downstream cancellation and applies the selected endpoint's deadline.
func (p *Proxy) Forward(w http.ResponseWriter, r *http.Request, id string) {
	u, ok := p.upstreams[id]
	if !ok {
		writeJSONError(w, http.StatusServiceUnavailable, "server_error", "service_unavailable", "selected endpoint is unavailable")
		return
	}

	// 继承下游取消信号并派生整体超时 ctx
	ctx, cancel := context.WithTimeout(r.Context(), u.timeout)
	defer cancel()

	// 构造发往上游的新请求（用 http.NewRequestWithContext，保留 r.Body 与 r.ContentLength）
	outReq, err := http.NewRequestWithContext(ctx, r.Method, u.endpointURL, r.Body)
	if err != nil {
		writeJSONError(w, http.StatusBadGateway, "api_error", "upstream_error", "upstream request failed")
		return
	}
	outReq.ContentLength = r.ContentLength

	for k, v := range u.headers {
		outReq.Header.Set(k, v)
	}
	outReq.Header.Set("Content-Type", "application/json")
	outReq.Header.Set("Authorization", "Bearer "+u.apiKey)
	outReq.Header.Set("X-Request-ID", r.Header.Get("X-Request-ID"))

	resp, err := p.transport.RoundTrip(outReq)
	if err != nil {
		// 客户端自己先取消了
		if r.Context().Err() != nil {
			return
		}
		var netErr net.Error
		// 把「整体超时」和「等响应头超时」都准确归到 504
		if errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &netErr) && netErr.Timeout()) {
			writeJSONError(w, http.StatusGatewayTimeout, "api_error", "request_timeout", "upstream request timeout")
			return
		}
		writeJSONError(w, http.StatusBadGateway, "api_error", "upstream_error", "upstream request failed")
		return
	}
	defer resp.Body.Close()

	// 只白名单透传 Content-Type 和 Retry-After：屏蔽上游的 Set-Cookie、内部追踪头、供应商特征头，防止泄露；
	for _, key := range []string{"Content-Type", "Retry-After"} {
		if v := resp.Header.Get(key); v != "" {
			w.Header().Set(key, v)
		}
	}
	w.Header().Set("Cache-Control", "no-store") // 禁止中间代理缓存用户的私密大模型对话；
	w.Header().Set("X-Accel-Buffering", "no")   // 告诉前面可能存在的 Nginx/Ingress 不要攒 SSE 缓冲，收到一块立刻吐给客户端
	w.WriteHeader(resp.StatusCode)

	flushEachChunk := isEventStream(resp.Header.Get("Content-Type"))
	_ = copyBody(w, resp.Body, flushEachChunk)

}

func copyBody(dst http.ResponseWriter, src io.Reader, flushEachChunk bool) error {
	bufPtr := bufferPool.Get().(*[streamBufferSize]byte)
	defer bufferPool.Put(bufPtr)

	buf := bufPtr[:]

	var controller *http.ResponseController
	if flushEachChunk {
		controller = http.NewResponseController(dst)
	}

	for {
		n, readErr := src.Read(buf)
		if n > 0 {
			if _, writeErr := dst.Write(buf[:n]); writeErr != nil {
				return writeErr
			}

			if flushEachChunk {
				if flushErr := controller.Flush(); flushErr != nil && !errors.Is(flushErr, http.ErrNotSupported) {
					return flushErr
				}
			}
		}

		if errors.Is(readErr, io.EOF) {
			return nil
		}
		if readErr != nil {
			return readErr
		}
	}
}

func isEventStream(contentType string) bool {
	return strings.HasPrefix(strings.ToLower(strings.TrimSpace(contentType)), "text/event-stream")
}

func writeJSONError(w http.ResponseWriter, status int, errType, code, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error": map[string]any{
			"message": message,
			"type":    errType,
			"param":   nil,
			"code":    code,
		},
	})
}

// CloseIdleConnections releases pooled connections after HTTP request draining.
func (p *Proxy) CloseIdleConnections() { p.transport.CloseIdleConnections() }
