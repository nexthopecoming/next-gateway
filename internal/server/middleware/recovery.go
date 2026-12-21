package middleware

import (
	"net/http"
	"runtime/debug"

	"github.com/gin-gonic/gin"
	"go.uber.org/zap"

	"github.com/nexthopecoming/next-gateway/internal/errcode"
	"github.com/nexthopecoming/next-gateway/internal/response"
)

// Recovery 捕获 panic，记录堆栈并返回 OpenAI 风格错误响应。
func Recovery(log *zap.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		defer func() {
			r := recover()
			if r == nil {
				return
			}
			// 让 net/http 自行处理连接中断。
			if r == http.ErrAbortHandler {
				panic(r)
			}

			log.Error("panic recovered",
				zap.Any("panic", r),
				zap.String("request_id", RequestIDFrom(c)),
				zap.String("method", c.Request.Method),
				zap.String("path", c.Request.URL.Path),
				zap.ByteString("stack", debug.Stack()),
			)

			if c.Writer.Written() {
				c.Abort()
				return
			}
			response.Abort(c, errcode.ErrInternal)
		}()
		c.Next()
	}
}
