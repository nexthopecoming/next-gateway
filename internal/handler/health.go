// Package handler 汇总 HTTP 处理函数。
package handler

import (
	"net/http"

	"github.com/gin-gonic/gin"
)

// Health 提供存活与就绪探针。
type Health struct {
	ready func() bool // 实时查询服务是否处于就绪接流状态的回调函数
}

// NewHealth 创建健康检查处理器，ready 为空时视为始终就绪。
func NewHealth(ready func() bool) *Health {
	if ready == nil {
		ready = func() bool { return true }
	}
	return &Health{ready: ready}
}

// Live 存活探针：进程仍在运行即返回 200。
func (h *Health) Live(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"status": "ok"})
}

// Ready 就绪探针：服务已完成初始化且正在接收流量时返回 200。
func (h *Health) Ready(c *gin.Context) {
	if !h.ready() {
		c.JSON(http.StatusServiceUnavailable, gin.H{"status": "unavailable"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"status": "ready"})
}
