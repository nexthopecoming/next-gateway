// Package response 统一 HTTP 响应输出，错误格式兼容 OpenAI API。
package response

import (
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/nexthopecoming/next-gateway/internal/errcode"
)

// ErrorBody 错误响应体，与 OpenAI 错误结构保持一致：
//
//	{"error": {"message": "...", "type": "invalid_request_error", "param": null, "code": "invalid_request"}}
type ErrorBody struct {
	Error ErrorDetail `json:"error"` // 错误详情外层包装对象
}

// ErrorDetail 错误详情。
type ErrorDetail struct {
	Message string  `json:"message"` // 面向调用方的可读错误描述
	Type    string  `json:"type"`    // OpenAI 风格错误大类（如 invalid_request_error / server_error）
	Param   *string `json:"param"`   // 触发错误的请求参数名（无特定参数时为 null）
	Code    string  `json:"code"`    // 稳定机器可读错误码（如 unauthorized / service_unavailable）
}

// JSON 输出 JSON 响应。
func JSON(c *gin.Context, status int, payload any) {
	c.JSON(status, payload)
}

// OK 输出 200 成功响应。
func OK(c *gin.Context, payload any) {
	JSON(c, http.StatusOK, payload)
}

// Abort 以业务错误中断请求，同时写入响应并登记到 gin 的 error 列表供访问日志使用。
func Abort(c *gin.Context, err error) {
	e := errcode.FromError(err)
	if e.Cause != nil {
		_ = c.Error(e.Cause)
	} else {
		_ = c.Error(e)
	}
	body := ErrorBody{
		Error: ErrorDetail{
			Message: e.Message,
			Type:    e.Type,
			Code:    e.Code,
		},
	}
	c.AbortWithStatusJSON(e.HTTPStatus, body)
}

// AbortWithCode 以最小信息中断请求。
func AbortWithCode(c *gin.Context, status int, typ, code, message string) {
	c.AbortWithStatusJSON(status, ErrorBody{
		Error: ErrorDetail{Message: message, Type: typ, Code: code},
	})
}
