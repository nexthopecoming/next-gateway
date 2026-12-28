// Package gateway 实现 OpenAI 兼容的 HTTP 数据面编排：
// 负责 Bearer 鉴权、全局并发准入、请求体有界读取、调用调度器拿租约、转发与脱敏摘要日志。
package gateway

import (
	"bytes"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/nexthopecoming/next-gateway/internal/errcode"
	"github.com/nexthopecoming/next-gateway/internal/proxy"
	"github.com/nexthopecoming/next-gateway/internal/response"
	"github.com/nexthopecoming/next-gateway/internal/scheduler"
	"go.uber.org/zap"
)

// Selector 是 gateway 使用方定义的路由小接口，具体调度策略由 app 层注入，避免反向依赖。
type Selector interface {
	Select(req scheduler.SelectRequest) (scheduler.Lease, error)
	Models() []string
}

// Forwarder 是 gateway 使用方定义的转发小接口，执行上游请求并返回结构化结果。
type Forwarder interface {
	Forward(http.ResponseWriter, *http.Request, proxy.Target) proxy.Result
}

const (
	defaultMaxConcurrent = 128     // 未显式指定时的默认全局最大并发数
	defaultMaxBodyBytes  = 1 << 20 // 未显式指定时的默认请求体大小上限（1 MiB）
)

// Option 是构造 Gateway 时使用的函数选项，用于配置可选依赖与运行参数。
type Option func(*options)

// options 汇总 Gateway 的内部构造参数，未通过 Option 覆盖的项保持默认值。
type options struct {
	apiKeys       []string    // 允许访问网关的 Bearer 密钥列表（初始化时转为 SHA-256 摘要存储）
	maxConcurrent int         // 网关进程级最大在途请求数，保护网关自身内存与协程
	maxBodyBytes  int64       // 单次请求体大小上限（防止大包打爆内存）
	logger        *zap.Logger // 结构化摘要日志记录器，为空时默认降级为 zap.NewNop()
}

// WithAPIKeys 配置允许访问网关的 Bearer 密钥列表。
func WithAPIKeys(keys []string) Option {
	return func(o *options) {
		o.apiKeys = keys
	}
}

// WithMaxConcurrent 配置网关进程级最大在途请求数。
func WithMaxConcurrent(n int) Option {
	return func(o *options) {
		o.maxConcurrent = n
	}
}

// WithMaxBodyBytes 配置单次请求体最大允许字节数。
func WithMaxBodyBytes(n int64) Option {
	return func(o *options) {
		o.maxBodyBytes = n
	}
}

// WithLogger 注入结构化摘要日志记录器；传入 nil 时忽略并保持默认无操作日志。
func WithLogger(log *zap.Logger) Option {
	return func(o *options) {
		if log != nil {
			o.logger = log
		}
	}
}

// Gateway 持有鉴权摘要、全局并发槽以及注入的调度器和转发器。
type Gateway struct {
	keys      [][32]byte    // 仅存密钥的 SHA-256 摘要，不存明文
	selector  Selector      // 路由与实例并发租约选择器
	forwarder Forwarder     // 上游请求转发器
	slots     chan struct{} // 带缓冲 Channel 作为非阻塞全局并发信号量
	maxBody   int64         // 单次请求体最大允许字节数
	log       *zap.Logger   // 脱敏摘要日志记录器
}

// New 使用必填依赖（selector、forwarder）与可选函数选项构造 Gateway。
func New(selector Selector, forwarder Forwarder, opts ...Option) (*Gateway, error) {
	if selector == nil || forwarder == nil {
		return nil, errors.New("missing gateway dependencies")
	}

	o := options{
		maxConcurrent: defaultMaxConcurrent,
		maxBodyBytes:  defaultMaxBodyBytes,
		logger:        zap.NewNop(),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}

	if o.maxConcurrent <= 0 || o.maxBodyBytes <= 0 {
		return nil, errors.New("invalid gateway limits")
	}

	g := &Gateway{
		keys:      make([][32]byte, 0, len(o.apiKeys)),
		selector:  selector,
		forwarder: forwarder,
		slots:     make(chan struct{}, o.maxConcurrent),
		maxBody:   o.maxBodyBytes,
		log:       o.logger,
	}

	for _, key := range o.apiKeys {
		if strings.TrimSpace(key) == "" {
			return nil, errors.New("empty gateway API key")
		}
		g.keys = append(g.keys, sha256.Sum256([]byte(key)))
	}

	return g, nil
}

// Authenticate 校验请求头中的 Bearer 密钥。
// 先对输入做 SHA-256，再与全部合法摘要逐一做常量时间比对（不提前 break），防止计时侧信道攻击。
func (g *Gateway) Authenticate(c *gin.Context) {
	value := c.GetHeader("Authorization")
	scheme, key, ok := strings.Cut(value, " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		response.Abort(c, errcode.ErrUnauthorized)
		return
	}

	digest := sha256.Sum256([]byte(key))
	match := 0
	for _, expected := range g.keys {
		match |= subtle.ConstantTimeCompare(digest[:], expected[:])
	}
	if match != 1 {
		response.Abort(c, errcode.ErrUnauthorized)
		return
	}

	c.Next()
}

// Models 处理 GET /v1/models，返回当前已配置的模型列表。
func (g *Gateway) Models(c *gin.Context) {
	names := g.selector.Models()
	data := make([]gin.H, 0, len(names))
	for _, name := range names {
		data = append(data, gin.H{"id": name, "object": "model", "created": 0, "owned_by": "next-gateway"})
	}

	c.JSON(http.StatusOK, gin.H{"object": "list", "data": data})
}

// Chat 处理 POST /v1/chat/completions，按固定顺序编排：
// 全局准入 → 有界读 Body 解析模型 → 调度拿单实例 Lease → 转发 → 打脱敏摘要日志 → 逆序释放槽位。
func (g *Gateway) Chat(c *gin.Context) {
	start := time.Now()

	// 1. 先抢网关全局并发槽再读 Body：满载时直接 503，避免大量并发或畸形大包占爆网关内存。
	// 使用带缓冲 Channel + select/default 实现非阻塞快速拒绝；defer 保证所有退出路径归还槽位。
	select {
	case g.slots <- struct{}{}:
		defer func() { <-g.slots }()
	default:
		c.Header("Retry-After", "1")
		response.Abort(c, errcode.ErrUnavailable.WithMessage("gateway concurrency limit reached"))
		return
	}

	// 2. 有界读取请求体（上限 MaxBodyBytes），超限时返回 413。
	// 保留原始字节体用于透传上游，只解码出路由所需的 model 字段，避免丢失厂商私有扩展字段。
	body, err := io.ReadAll(http.MaxBytesReader(c.Writer, c.Request.Body, g.maxBody))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			response.Abort(c, errcode.New("request_too_large", http.StatusRequestEntityTooLarge, errcode.TypeInvalidRequest, "request body too large"))
		} else {
			response.Abort(c, errcode.ErrBadRequest)
		}
		return
	}

	var request struct {
		Model string `json:"model"`
	}
	if err := json.Unmarshal(body, &request); err != nil || strings.TrimSpace(request.Model) == "" {
		response.Abort(c, errcode.ErrBadRequest.WithMessage("valid JSON with a non-empty model is required"))
		return
	}

	// 3. 调度选实例并预占单实例并发槽（Lease）：
	// X-Session-ID 仅用于一致性哈希选址，绝不记录原值也不透传给上游。
	sessionID := strings.TrimSpace(c.GetHeader("X-Session-ID"))
	lease, err := g.selector.Select(scheduler.SelectRequest{
		Model:     request.Model,
		SessionID: sessionID,
	})
	// 精确区分 503（已知模型全部实例满载）与 404（模型未配置且无 default_provider）。
	if err != nil {
		if errors.Is(err, scheduler.ErrNoAvailableEndpoint) {
			c.Header("Retry-After", "1")
			response.Abort(c, errcode.ErrUnavailable.WithMessage("no available upstream endpoint"))
			return
		}
		response.Abort(c, errcode.ErrNotFound.WithMessage("model is not configured"))
		return
	}
	// 拿到租约立刻登记释放：无论正常结束、超时、客户端取消 SSE 还是 panic，单实例 inflight 都会幂等归还。
	defer lease.Release()

	// 4. 用原始字节重建上游请求体，继承下游 Context 取消信号并透传 X-Request-ID。
	r := c.Request.Clone(c.Request.Context())
	r.Body = io.NopCloser(bytes.NewReader(body))
	r.ContentLength = int64(len(body))
	r.Header.Set("X-Request-ID", c.Writer.Header().Get("X-Request-ID"))

	target := proxy.Target{
		ID:                     lease.EndpointID,
		BaseURL:                lease.Target.BaseURL,
		APIKey:                 lease.Target.APIKey,
		Headers:                lease.Target.Headers,
		Timeout:                lease.Target.Timeout,
		StreamIdleTimeout:      lease.Target.StreamIdleTimeout,
		DownstreamWriteTimeout: lease.Target.DownstreamWriteTimeout,
	}

	res := g.forwarder.Forward(c.Writer, r, target)

	// 5. 输出结构化脱敏摘要日志（仅记元数据、TTFC 和终止态，严禁记录提示词正文、密钥和 SessionID）。
	fields := []zap.Field{
		zap.String("request_id", c.Writer.Header().Get("X-Request-ID")),
		zap.String("model", request.Model),
		zap.String("endpoint", lease.EndpointID),
		zap.Int("status", res.StatusCode),
		zap.Bool("stream", res.Stream),
		zap.String("outcome", string(res.Outcome)),
		zap.Duration("ttfc", res.TTFC),
		zap.Int64("bytes_sent", res.BytesSent),
		zap.Duration("latency", time.Since(start)),
		zap.Uint64("generation", lease.Generation),
	}
	if res.Outcome == proxy.OutcomeOK || res.Outcome == proxy.OutcomeClientCanceled {
		g.log.Info("chat request completed", fields...)
	} else {
		g.log.Warn("chat request completed", fields...)
	}
}
