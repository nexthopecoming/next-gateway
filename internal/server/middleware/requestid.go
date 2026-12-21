// Package middleware 提供 Gin 中间件：请求 ID、访问日志、panic 恢复与 CORS。
package middleware

import (
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

const (
	// HeaderRequestID 请求 ID 头。
	HeaderRequestID = "X-Request-ID"
	// ContextKeyRequestID gin context 中的请求 ID 键。
	ContextKeyRequestID = "request_id"
)

// RequestID 为每个请求生成或透传请求 ID，写入响应头与 gin context。
func RequestID() gin.HandlerFunc {
	return func(c *gin.Context) {
		rid := c.GetHeader(HeaderRequestID)
		if rid == "" {
			rid = uuid.NewString()
		}
		c.Set(ContextKeyRequestID, rid)
		c.Header(HeaderRequestID, rid)
		c.Next()
	}
}

// RequestIDFrom 从 gin context 读取请求 ID。
func RequestIDFrom(c *gin.Context) string {
	if v, ok := c.Get(ContextKeyRequestID); ok {
		if s, ok := v.(string); ok {
			return s
		}
	}
	return ""
}
