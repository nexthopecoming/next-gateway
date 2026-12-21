// Package errcode 定义业务错误码，错误响应兼容 OpenAI 的错误格式。
package errcode

import (
	"errors"
	"fmt"
	"net/http"
)

// OpenAI 风格错误类型。
const (
	TypeInvalidRequest = "invalid_request_error"
	TypeAuthentication = "authentication_error"
	TypePermission     = "permission_error"
	TypeNotFound       = "not_found_error"
	TypeRateLimit      = "rate_limit_error"
	TypeServer         = "server_error"
	TypeAPI            = "api_error"
)

// Error 业务错误，携带 HTTP 状态码与对外展示的错误码。
type Error struct {
	Code       string // 业务错误码，返回给调用方
	Type       string // OpenAI 风格错误类型
	Message    string // 错误描述
	HTTPStatus int    // HTTP 状态码
	Cause      error  // 原始错误，仅用于日志，不对外暴露
}

// Error 实现 error 接口。
func (e *Error) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("%s: %v", e.Message, e.Cause)
	}
	return e.Message
}

// Unwrap 支持 errors.Is / errors.As。
func (e *Error) Unwrap() error { return e.Cause }

// New 创建一个业务错误。
func New(code string, status int, typ, message string) *Error {
	return &Error{Code: code, Type: typ, Message: message, HTTPStatus: status}
}

// WithMessage 返回带自定义描述的错误副本，不修改原错误。
func (e *Error) WithMessage(format string, args ...any) *Error {
	c := *e
	if len(args) == 0 {
		c.Message = format
	} else {
		c.Message = fmt.Sprintf(format, args...)
	}
	return &c
}

// WithCause 返回带原始错误的错误副本，不修改原错误。
func (e *Error) WithCause(err error) *Error {
	c := *e
	c.Cause = err
	return &c
}

// 预定义错误码，业务中可直接使用或基于其派生。
var (
	ErrBadRequest       = New("invalid_request", http.StatusBadRequest, TypeInvalidRequest, "invalid request")
	ErrUnauthorized     = New("invalid_api_key", http.StatusUnauthorized, TypeAuthentication, "invalid authentication credentials")
	ErrForbidden        = New("forbidden", http.StatusForbidden, TypePermission, "permission denied")
	ErrNotFound         = New("not_found", http.StatusNotFound, TypeNotFound, "resource not found")
	ErrMethodNotAllowed = New("method_not_allowed", http.StatusMethodNotAllowed, TypeInvalidRequest, "method not allowed")
	ErrConflict         = New("conflict", http.StatusConflict, TypeInvalidRequest, "resource conflict")
	ErrTooManyRequests  = New("rate_limit_exceeded", http.StatusTooManyRequests, TypeRateLimit, "rate limit exceeded")
	ErrInternal         = New("internal_error", http.StatusInternalServerError, TypeServer, "internal server error")
	ErrUnavailable      = New("service_unavailable", http.StatusServiceUnavailable, TypeServer, "service unavailable")
	ErrTimeout          = New("request_timeout", http.StatusGatewayTimeout, TypeServer, "upstream request timeout")
)

// FromError 将任意 error 归一化为 *Error，未知错误统一视为内部错误。
func FromError(err error) *Error {
	if err == nil {
		return ErrInternal
	}
	var e *Error
	if errors.As(err, &e) {
		return e
	}
	return ErrInternal.WithCause(err)
}
