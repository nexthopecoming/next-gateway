// Package proxy 负责上游 HTTP 连接池管理、流式/普通请求转发、三段超时与 SSE 旁路观测。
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

const (
	streamBufferSize             = 32 * 1024        // 流式转发复用缓冲区固定大小（32 KiB）
	defaultMaxIdleConns          = 256              // 共享连接池默认总空闲连接上限
	defaultMaxIdleConnsPerHost   = 64               // 共享连接池默认单主机空闲连接上限
	defaultResponseHeaderTimeout = 30 * time.Second // 默认等待上游响应头超时
)

// Option 是构造 Proxy 时使用的函数选项，用于微调共享连接池参数，支持零值消歧与向后兼容扩展。
type Option func(*transportOptions)

// transportOptions 汇总共享 http.Transport 的可调参数。
type transportOptions struct {
	maxIdleConns          int           // 连接池总空闲连接上限
	maxIdleConnsPerHost   int           // 单上游主机空闲连接上限
	responseHeaderTimeout time.Duration // 等待上游返回响应头的超时时间（0 表示不限制）
}

// WithMaxIdleConns 配置共享连接池的最大总空闲连接数。
func WithMaxIdleConns(n int) Option {
	return func(o *transportOptions) {
		o.maxIdleConns = n
	}
}

// WithMaxIdleConnsPerHost 配置单个上游主机的最大空闲连接数。
func WithMaxIdleConnsPerHost(n int) Option {
	return func(o *transportOptions) {
		o.maxIdleConnsPerHost = n
	}
}

// WithResponseHeaderTimeout 配置等待上游响应头的超时时间（显式传 0 表示不限制）。
func WithResponseHeaderTimeout(d time.Duration) Option {
	return func(o *transportOptions) {
		o.responseHeaderTimeout = d
	}
}

// 复用固定 32KiB 数组指针：
// 1. 存指针而非 []byte 值切片，避免 Put 装箱成 any 时额外堆分配；
// 2. 固定长度不会扩容，天然避免偶发大块滞留在 sync.Pool 中抬高内存水位。
var bufferPool = sync.Pool{
	New: func() any {
		return new([streamBufferSize]byte)
	},
}

var ErrUpstreamIdleTimeout = errors.New("upstream stream idle timeout")

// Target 定义单个可寻址上游推理实例的静态传输与超时配置。
type Target struct {
	ID                     string            // 上游实例唯一标识
	BaseURL                string            // 上游基础地址（含 API 前缀）
	APIKey                 string            // 发往上游的 Bearer 凭据
	Headers                map[string]string // 附加给该上游的自定义请求头
	Timeout                time.Duration     // 单次请求整体超时（含流式传输）
	StreamIdleTimeout      time.Duration     // 上游流式读空闲超时（0 表示不限制）
	DownstreamWriteTimeout time.Duration     // 下游客户端单块写入超时（0 表示不限制）
}

// upstream 是校验并规范化后的内部上游只读配置。
type upstream struct {
	endpointURL            string            // 预拼接好的完整转发地址（如 .../v1/chat/completions）
	apiKey                 string            // 上游 Bearer 密钥（为空时不注入 Authorization 头，兼容免鉴权本地引擎）
	headers                map[string]string // 深拷贝后的自定义请求头，运行期只读并发安全
	timeout                time.Duration     // 整体请求超时
	streamIdleTimeout      time.Duration     // 上游流式读空闲超时
	downstreamWriteTimeout time.Duration     // 下游单块写入超时
}

// Proxy 在所有上游目标间共享同一个 http.Transport 连接池，支持高并发安全调用。
type Proxy struct {
	transport *http.Transport     // 全局共享连接池（复用 TCP/TLS 连接，统一控制响应头超时）
	upstreams map[string]upstream // 实例 ID 到上游配置的只读映射表
}

// New 校验上游目标列表并构建共享连接池的 Proxy；可选参数通过 Option 覆盖默认值。
func New(targets []Target, opts ...Option) (*Proxy, error) {
	to := transportOptions{
		maxIdleConns:          defaultMaxIdleConns,
		maxIdleConnsPerHost:   defaultMaxIdleConnsPerHost,
		responseHeaderTimeout: defaultResponseHeaderTimeout,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&to)
		}
	}
	if to.maxIdleConns < 0 || to.maxIdleConnsPerHost < 0 || to.responseHeaderTimeout < 0 {
		return nil, errors.New("invalid proxy transport options")
	}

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
	transport.MaxIdleConns = to.maxIdleConns
	transport.MaxIdleConnsPerHost = to.maxIdleConnsPerHost
	transport.ResponseHeaderTimeout = to.responseHeaderTimeout

	result := &Proxy{
		transport: transport,
		upstreams: make(map[string]upstream, len(targets)),
	}

	for _, p := range targets {
		result.upstreams[p.ID] = upstream{
			endpointURL:            strings.TrimRight(p.BaseURL, "/") + "/chat/completions",
			apiKey:                 p.APIKey,
			headers:                maps.Clone(p.Headers), // 保证 u.headers 运行期永远只读、天然并发安全
			timeout:                p.Timeout,
			streamIdleTimeout:      p.StreamIdleTimeout,
			downstreamWriteTimeout: p.DownstreamWriteTimeout,
		}
	}

	return result, nil
}

// Forward 继承下游取消信号并施加单实例整体超时，完成白名单头清洗、流式转发与结果归类。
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
	if u.apiKey != "" {
		outReq.Header.Set("Authorization", "Bearer "+u.apiKey)
	}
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
	stats := copyBody(w, resp.Body, flushEachChunk, start, u.streamIdleTimeout, u.downstreamWriteTimeout, cancel)

	return Result{
		StatusCode: resp.StatusCode,
		Stream:     flushEachChunk,
		Outcome:    classifyOutcome(r.Context().Err(), resp.StatusCode, flushEachChunk, stats),
		TTFC:       stats.ttfc,
		BytesSent:  stats.bytesSent,
	}
}

// copyBody 从上游响应体循环读取字节块并写入下游，同时协调三项核心能力：
// 1. 复用 32KiB 固定数组指针缓冲（sync.Pool）降低 GC；
// 2. 分别施加“上游读空闲超时”与“下游逐块写超时”，防止上游假死或慢客户端占死并发槽；
// 3. SSE 场景下逐块 Flush 并喂给旁路 sseInspector，提取真实 TTFC 与 [DONE] 完结标志。
func copyBody(dst http.ResponseWriter, src io.Reader, flushEachChunk bool, start time.Time, idleTimeout time.Duration, writeTimeout time.Duration, cancelUpstream context.CancelFunc) (stats copyStats) {
	bufPtr := bufferPool.Get().(*[streamBufferSize]byte)
	defer bufferPool.Put(bufPtr)

	buf := bufPtr[:]

	var inspector *sseInspector
	if flushEachChunk {
		inspector = newSSEInspector(start)
		defer func() {
			stats.ttfc = inspector.ttfc
			stats.seenDone = inspector.seenDone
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
			// 写成功之后累计字节数，并顺手喂给 SSE 旁路检查器
			stats.bytesSent += int64(n)
			if inspector != nil {
				inspector.Feed(buf[:n])
			}

			if flushEachChunk {
				if flushErr := controller.Flush(); flushErr != nil && !errors.Is(flushErr, http.ErrNotSupported) {
					stats.writeErr = flushErr
					return stats
				}
			}
		}

		if errors.Is(readErr, io.EOF) {
			if inspector != nil {
				inspector.Finish()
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

// isEventStream 根据响应头的 Content-Type 判断本次响应是否为 SSE 流式输出。
func isEventStream(contentType string) bool {
	return strings.HasPrefix(strings.ToLower(strings.TrimSpace(contentType)), "text/event-stream")
}

// writeJSONError 在尚未提交响应头前（如上游连接失败 502 / 超时 504），写出 OpenAI 兼容错误 JSON。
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

// CloseIdleConnections 在 HTTP 服务排空完成后释放连接池中的空闲连接。
func (p *Proxy) CloseIdleConnections() { p.transport.CloseIdleConnections() }
