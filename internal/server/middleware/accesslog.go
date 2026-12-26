package middleware

import (
	"time"

	"github.com/gin-gonic/gin"
	"go.uber.org/zap"
)

// AccessLog 记录每个 HTTP 请求的访问日志，按响应状态码分级输出（5xx→Error，4xx→Warn，其余→Info）。
func AccessLog(log *zap.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		// 先执行后续处理器链，待请求完全结束后统一采集最终状态码、响应字节数与总耗时。
		c.Next()

		fields := []zap.Field{
			zap.String("request_id", RequestIDFrom(c)),
			zap.String("method", c.Request.Method),
			zap.String("path", c.Request.URL.Path),
			zap.Int("status", c.Writer.Status()),
			zap.Int("size", c.Writer.Size()),
			zap.Duration("latency", time.Since(start)),
			zap.String("client_ip", c.ClientIP()),
			zap.String("user_agent", c.Request.UserAgent()),
		}

		// 禁止记录原始查询串（防止 URL 中误带 api_key/token 泄露到日志），仅标记是否含查询参数。
		if c.Request.URL.RawQuery != "" {
			fields = append(fields, zap.Bool("has_query", true))
		}
		if errs := c.Errors.ByType(gin.ErrorTypePrivate).String(); errs != "" {
			fields = append(fields, zap.String("errors", errs))
		}
		if e := c.Errors.Last(); e != nil && c.Writer.Status() >= 500 {
			fields = append(fields, zap.NamedError("cause", e.Err))
		}

		switch status := c.Writer.Status(); {
		case status >= 500:
			log.Error("http request", fields...)
		case status >= 400:
			log.Warn("http request", fields...)
		default:
			log.Info("http request", fields...)
		}
	}
}
