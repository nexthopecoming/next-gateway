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
	"sync/atomic"
	"time"
)

const streamBufferSize = 32 * 1024

// 复用固定 32KiB 数组指针：
// 1. 存指针而非 []byte 值切片，避免 Put 装箱成 any 时额外堆分配；
// 2. 固定长度不会扩容，天然避免偶发大块滞留在 sync.Pool 中抬高内存水位。
var bufferPool = sync.Pool{
	New: func() any {
		return new([streamBufferSize]byte)
	},
}

var ErrUpstreamIdleTimeout = errors.New("upstream stream idle timeout")

// Target contains static transport settings for one addressable inference endpoint.
type Target struct {
	ID                     string
	BaseURL                string
	APIKey                 string
	Headers                map[string]string
	Timeout                time.Duration
	StreamIdleTimeout      time.Duration
	DownstreamWriteTimeout time.Duration
}

type upstream struct {
	endpointURL            string
	apiKey                 string
	headers                map[string]string
	timeout                time.Duration
	StreamIdleTimeout      time.Duration
	DownstreamWriteTimeout time.Duration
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
		if p.StreamIdleTimeout < 0 {
			return nil, fmt.Errorf("stream_idle_timeout < 0")
		}
		if p.DownstreamWriteTimeout < 0 {
			return nil, fmt.Errorf("downstream_write_timeout < 0")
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
			endpointURL:            strings.TrimRight(p.BaseURL, "/") + "/chat/completions",
			apiKey:                 p.APIKey,
			headers:                maps.Clone(p.Headers), // 保证 u.headers 运行期永远只读、天然并发安全
			timeout:                p.Timeout,
			StreamIdleTimeout:      p.StreamIdleTimeout,
			DownstreamWriteTimeout: p.DownstreamWriteTimeout,
		}
	}
	return result, nil
}

// Forward retains downstream cancellation and applies the selected endpoint's deadline.
func (p *Proxy) Forward(w http.ResponseWriter, r *http.Request, id string) Result {
	start := time.Now()
	u, ok := p.upstreams[id]
	if !ok {
		writeJSONError(w, http.StatusServiceUnavailable, "server_error", "service_unavailable", "selected endpoint is unavailable")
		return Result{StatusCode: http.StatusServiceUnavailable, Outcome: OutcomeUpstreamError}
	}

	// 继承下游取消信号并派生整体超时 ctx
	ctx, cancel := context.WithTimeout(r.Context(), u.timeout)
	defer cancel()

	// 构造发往上游的新请求（用 http.NewRequestWithContext，保留 r.Body 与 r.ContentLength）
	outReq, err := http.NewRequestWithContext(ctx, r.Method, u.endpointURL, r.Body)
	if err != nil {
		writeJSONError(w, http.StatusBadGateway, "api_error", "upstream_error", "upstream request failed")
		return Result{StatusCode: http.StatusBadGateway, Outcome: OutcomeUpstreamError}
	}
	outReq.ContentLength = r.ContentLength

	// 只放行白名单请求头，绝不复制客户端原始 r.Header（防止 Cookie / X-Session-ID / 网关密钥越界透传）。
	// 先写自定义 headers，再写网关强约束头，避免配置误覆盖 Authorization 与 X-Request-ID。
	for k, v := range u.headers {
		outReq.Header.Set(k, v)
	}
	outReq.Header.Set("Content-Type", "application/json")
	outReq.Header.Set("Authorization", "Bearer "+u.apiKey)
	outReq.Header.Set("X-Request-ID", r.Header.Get("X-Request-ID"))

	// 直接调用 Transport.RoundTrip 而非 http.Client.Do：
	// 不跟随 302 重定向（防上游密钥泄露给跳转目标）、不附带 CookieJar、直接复用共享连接池。
	resp, err := p.transport.RoundTrip(outReq)
	if err != nil {
		// 客户端自己先取消了
		if r.Context().Err() != nil {
			return Result{Outcome: OutcomeClientCanceled}
		}
		var netErr net.Error
		// 把「整体超时」和「等响应头超时」都准确归到 504
		if errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &netErr) && netErr.Timeout()) {
			writeJSONError(w, http.StatusGatewayTimeout, "api_error", "request_timeout", "upstream request timeout")
			return Result{StatusCode: http.StatusGatewayTimeout, Outcome: OutcomeUpstreamTimeout}
		}
		writeJSONError(w, http.StatusBadGateway, "api_error", "upstream_error", "upstream request failed")
		return Result{StatusCode: http.StatusBadGateway, Outcome: OutcomeUpstreamError}
	}
	defer resp.Body.Close()

	// 只白名单透传 Content-Type 和 Retry-After：屏蔽上游的 Set-Cookie、内部追踪头、供应商特征头，防止泄露；
	for _, key := range []string{"Content-Type", "Retry-After"} {
		if v := resp.Header.Get(key); v != "" {
			w.Header().Set(key, v)
		}
	}
	// 响应头必须在 WriteHeader 前完成设置；一旦 WriteHeader 提交响应，后续 copyBody 出错只能中断连接，不能再改写状态码或追加错误 JSON。
	w.Header().Set("Cache-Control", "no-store") // 禁止中间代理缓存用户的私密大模型对话；
	w.Header().Set("X-Accel-Buffering", "no")   // 告诉前面可能存在的 Nginx/Ingress 不要攒 SSE 缓冲，收到一块立刻吐给客户端
	w.WriteHeader(resp.StatusCode)

	flushEachChunk := isEventStream(resp.Header.Get("Content-Type"))
	stats := copyBody(w, resp.Body, flushEachChunk, start, u.StreamIdleTimeout, u.DownstreamWriteTimeout, cancel)
	return Result{
		StatusCode: resp.StatusCode,
		Stream:     flushEachChunk,
		Outcome:    classifyOutcome(r.Context().Err(), resp.StatusCode, flushEachChunk, stats),
		TTFC:       stats.ttfc,
		BytesSent:  stats.bytesSent,
	}
}

func copyBody(dst http.ResponseWriter, src io.Reader, flushEachChunk bool, start time.Time, idleTimeout time.Duration, writeTimeout time.Duration, cancelUpstream context.CancelFunc) (stats copyStats) {
	bufPtr := bufferPool.Get().(*[streamBufferSize]byte)
	defer bufferPool.Put(bufPtr)

	buf := bufPtr[:]

	var inspactor *sseInspector
	if flushEachChunk {
		inspactor = newSSEInspector(start)
		defer func() {
			stats.ttfc = inspactor.ttfc
			stats.seenDone = inspactor.seenDone
		}()
	}

	controller := http.NewResponseController(dst)
	// Server.WriteTimeout 为 0 以兼容长 SSE 流，但写每块前会刷新写期限防慢客户端永久占槽；
	// 退出时用零值 time.Time{} 清除期限，避免残留 deadline 污染 HTTP/1.1 Keep-Alive 复用的底层 TCP 连接。
	if writeTimeout > 0 {
		defer func() {
			_ = controller.SetWriteDeadline(time.Time{})
		}()
	}

	// 上游流式读空闲超时：复用单个 time.AfterFunc 定时器（零额外读协程、无泄漏）。
	// 超时回调触发外层 cancelUpstream()，底层 Transport 会关闭上游连接从而唤醒阻塞中的 src.Read。
	var idleTimer *time.Timer
	var idleTimedOut atomic.Bool
	if idleTimeout > 0 {
		idleTimer = time.AfterFunc(idleTimeout, func() {
			idleTimedOut.Store(true)
			cancelUpstream()
		})
		defer idleTimer.Stop()
	}

	for {
		// 仅在 src.Read 期间计时：读前 Reset、读完立刻 Stop，确保慢客户端写耗时不会误算为上游假死。
		if idleTimer != nil {
			idleTimer.Reset(idleTimeout)
		}

		n, readErr := src.Read(buf)

		if idleTimer != nil {
			idleTimer.Stop()
		}

		if n > 0 {
			// 写下游前逐块刷新写期限：健康长流每吐一块即续命，卡死不收包的慢客户端超期后立刻报错退场并释放槽位。
			if writeTimeout > 0 {
				if err := controller.SetWriteDeadline(time.Now().Add(writeTimeout)); err != nil && !errors.Is(err, http.ErrNotSupported) {
					stats.writeErr = err
					return stats
				}
			}

			// 必须检查 Write/Flush 错误：下游断开或写超时立即 return，触发外层 defer resp.Body.Close() 与 cancel() 掐断上游推理。
			if _, writeErr := dst.Write(buf[:n]); writeErr != nil {
				stats.writeErr = writeErr
				return stats
			}
			// 写成功之后累计字节数，并顺手喂给SSE 旁路检查器
			stats.bytesSent += int64(n)
			if inspactor != nil {
				inspactor.Feed(buf[:n])
			}

			if flushEachChunk {
				if flushErr := controller.Flush(); flushErr != nil && !errors.Is(flushErr, http.ErrNotSupported) {
					stats.writeErr = flushErr
					return stats
				}
			}
		}

		if errors.Is(readErr, io.EOF) {
			if inspactor != nil {
				inspactor.Finish()
			}
			return stats
		}
		if readErr != nil {
			// 定时器触发 cancelUpstream() 与客户端主动取消都会让 src.Read 返回 context.Canceled，
			// 依靠 idleTimedOut 原子标记精准区分“上游假死（故障）”与“客户端取消（非上游故障）”。
			if idleTimedOut.Load() {
				stats.readErr = ErrUpstreamIdleTimeout
			} else {
				stats.readErr = readErr
			}
			return stats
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
