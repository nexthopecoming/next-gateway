package middleware

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"

	"github.com/nexthopecoming/next-gateway/internal/config"
)

// CORS 处理跨域请求，配置关闭时直接放行。
func CORS(cfg config.CORS) gin.HandlerFunc {
	if !cfg.Enabled {
		return func(c *gin.Context) { c.Next() }
	}

	allowAll := contains(cfg.AllowOrigins, "*")

	return func(c *gin.Context) {
		// 1. 解析 Origin 请求头，非跨域请求直接放行。
		origin := c.GetHeader("Origin")
		if origin == "" {
			c.Next()
			return
		}

		// 2. 校验来源是否命中白名单（通配符与凭据模式不可同时输出 "*"）。
		allowOrigin := ""
		switch {
		case allowAll && !cfg.AllowCredentials:
			allowOrigin = "*"
		case allowAll:
			// 携带凭证时不能使用通配符，需回显具体 Origin。
			allowOrigin = origin
		case contains(cfg.AllowOrigins, origin):
			allowOrigin = origin
		}

		if allowOrigin == "" {
			if c.Request.Method == http.MethodOptions {
				c.AbortWithStatus(http.StatusForbidden)
				return
			}
			c.Next()
			return
		}

		// 3. 写入基础跨域响应头；附带 Vary: Origin 避免 CDN/代理缓存串源。
		h := c.Writer.Header()
		h.Set("Access-Control-Allow-Origin", allowOrigin)
		h.Add("Vary", "Origin")
		if cfg.AllowCredentials {
			h.Set("Access-Control-Allow-Credentials", "true")
		}
		if len(cfg.ExposeHeaders) > 0 {
			h.Set("Access-Control-Expose-Headers", strings.Join(cfg.ExposeHeaders, ", "))
		}

		// 4. 处理浏览器 OPTIONS 预检请求，直接返回 204 No Content 终止后续链条。
		if c.Request.Method == http.MethodOptions {
			if len(cfg.AllowMethods) > 0 {
				h.Set("Access-Control-Allow-Methods", strings.Join(cfg.AllowMethods, ", "))
			}
			switch {
			case contains(cfg.AllowHeaders, "*"):
				if reqHeaders := c.GetHeader("Access-Control-Request-Headers"); reqHeaders != "" {
					h.Set("Access-Control-Allow-Headers", reqHeaders)
				}
			case len(cfg.AllowHeaders) > 0:
				h.Set("Access-Control-Allow-Headers", strings.Join(cfg.AllowHeaders, ", "))
			}
			if cfg.MaxAge > 0 {
				h.Set("Access-Control-Max-Age", strconv.Itoa(cfg.MaxAge))
			}
			c.AbortWithStatus(http.StatusNoContent)
			return
		}

		c.Next()
	}
}

// contains 判断目标字符串是否在白名单切片中。
func contains(list []string, target string) bool {
	for _, v := range list {
		if v == target {
			return true
		}
	}
	return false
}
