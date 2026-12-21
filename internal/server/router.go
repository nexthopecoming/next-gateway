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

// NewRouter 组装 Gin 引擎：中间件、基础路由与后续 AI 能力的挂载点。
func NewRouter(cfg *config.Config, log *zap.Logger, ready func() bool, g *gateway.Gateway) *gin.Engine {
	if cfg.App.Debug {
		gin.SetMode(gin.DebugMode)
	} else {
		gin.SetMode(gin.ReleaseMode)
	}

	r := gin.New()
	// 不信任代理头时传 nil，避免伪造 X-Forwarded-For 影响审计。
	if len(cfg.Server.TrustedProxies) == 0 {
		_ = r.SetTrustedProxies(nil)
	} else if err := r.SetTrustedProxies(cfg.Server.TrustedProxies); err != nil {
		log.Warn("设置可信代理失败，将不信任任何代理", zap.Error(err))
		_ = r.SetTrustedProxies(nil)
	}
	r.HandleMethodNotAllowed = true
	r.RedirectTrailingSlash = false

	r.Use(
		middleware.RequestID(),
		middleware.AccessLog(log.Named("access")),
		middleware.Recovery(log.Named("recovery")),
		middleware.CORS(cfg.Server.CORS),
	)

	health := handler.NewHealth(ready)
	r.GET("/healthz", health.Live)
	r.GET("/readyz", health.Ready)
	r.GET("/version", handler.Version)

	// 404 / 405 统一返回 OpenAI 风格错误。
	r.NoRoute(func(c *gin.Context) {
		response.Abort(c, errcode.ErrNotFound.WithMessage("route %s %s not found", c.Request.Method, c.Request.URL.Path))
	})
	r.NoMethod(func(c *gin.Context) {
		response.Abort(c, errcode.ErrMethodNotAllowed.WithMessage("method %s not allowed on %s", c.Request.Method, c.Request.URL.Path))
	})

	v1 := r.Group("/v1", g.Authenticate)
	v1.POST("/chat/completions", g.Chat)
	v1.GET("/models", g.Models)

	return r
}
