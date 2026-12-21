package handler

import (
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/nexthopecoming/next-gateway/internal/version"
)

// Version 返回构建版本信息。
func Version(c *gin.Context) {
	c.JSON(http.StatusOK, version.Get())
}
