package middleware

import (
	"net/http"
	"runtime/debug"

	"github.com/gin-gonic/gin"
	"go.uber.org/zap"

	"github.com/nexthopecoming/next-gateway/internal/errcode"
	"github.com/nexthopecoming/next-gateway/internal/response"
)

// Recovery 捕获业务处理器中的 panic，记录完整堆栈并返回 OpenAI 风格 500 错误，避免单个请求击垮整个进程。
func Recovery(log *zap.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		defer func() {
			r := recover()
			if r == nil {
				return
			}

			// http.ErrAbortHandler 是 net/http 用来静默中止流式响应连接的特殊哨兵值，
			// 必须重新 panic 交还给 http.Server 自行断开连接，不能当成业务 500 吞掉。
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

			// 若响应头已经提交（例如 SSE 写到一半发生 panic），不能再覆盖写 500 JSON，直接中止即可。
			if c.Writer.Written() {
				c.Abort()
				return
			}
			response.Abort(c, errcode.ErrInternal)
		}()

		c.Next()
	}
}
