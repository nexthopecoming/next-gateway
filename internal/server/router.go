package server

import (
	"github.com/gin-gonic/gin"
	"go.uber.org/zap"

	"github.com/nexthopecoming/next-gateway/internal/config"
	"github.com/nexthopecoming/next-gateway/internal/errcode"
	"github.com/nexthopecoming/next-gateway/internal/gateway"
	"github.com/nexthopecoming/next-gateway/internal/handler"
	"github.com/nexthopecoming/next-gateway/internal/response"
	"github.com/nexthopecoming/next-gateway/internal/server/middleware"
)

// NewRouter 组装 Gin 引擎：中间件、基础路由与 AI 网关接口的挂载点。
// 注意：router 只负责绑定已构造好的处理器，不负责创建调度器、连接池或业务依赖。
func NewRouter(cfg *config.Config, log *zap.Logger, ready func() bool, g *gateway.Gateway) *gin.Engine {
	if cfg.App.Debug {
		gin.SetMode(gin.DebugMode)
	} else {
		gin.SetMode(gin.ReleaseMode)
	}

	// 使用 gin.New() 而非 gin.Default()，以便显式控制中间件顺序并接入 zap 日志。
	r := gin.New()

	// 不信任代理头时传 nil，避免客户端伪造 X-Forwarded-For 污染审计与限流 IP。
	if len(cfg.Server.TrustedProxies) == 0 {
		_ = r.SetTrustedProxies(nil)
	} else if err := r.SetTrustedProxies(cfg.Server.TrustedProxies); err != nil {
		log.Warn("设置可信代理失败，将不信任任何代理", zap.Error(err))
		_ = r.SetTrustedProxies(nil)
	}

	// 开启 405 Method Not Allowed 语义，关闭尾部斜杠自动 301 重定向（避免 POST 请求被重定向丢 Body）。
	r.HandleMethodNotAllowed = true
	r.RedirectTrailingSlash = false

	// 中间件注册顺序：先生成 RequestID → 再记访问日志 → 再用 Recovery 兜底 panic → 最后处理 CORS。
	r.Use(
		middleware.RequestID(),
		middleware.AccessLog(log.Named("access")),
		middleware.Recovery(log.Named("recovery")),
		middleware.CORS(cfg.Server.CORS),
	)

	// 运维探针与版本接口免鉴权，供 K8s / 负载均衡直接探测。
	health := handler.NewHealth(ready)
	r.GET("/healthz", health.Live)
	r.GET("/readyz", health.Ready)
	r.GET("/version", handler.Version)

	// 未命中路由（404）与方法不允许（405）统一返回 OpenAI 风格错误 JSON。
	r.NoRoute(func(c *gin.Context) {
		response.Abort(c, errcode.ErrNotFound.WithMessage("route %s %s not found", c.Request.Method, c.Request.URL.Path))
	})
	r.NoMethod(func(c *gin.Context) {
		response.Abort(c, errcode.ErrMethodNotAllowed.WithMessage("method %s not allowed on %s", c.Request.Method, c.Request.URL.Path))
	})

	// /v1 业务接口组统一挂载网关 Bearer 鉴权中间件。
	v1 := r.Group("/v1", g.Authenticate)
	v1.POST("/chat/completions", g.Chat)
	v1.GET("/models", g.Models)

	return r
}
