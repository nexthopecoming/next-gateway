package proxy

import (
	"context"
	"errors"
	"net/http"
	"time"
)

type Outcome string

const (
	OutcomeOK                  Outcome = "ok"
	OutcomeUpstreamError       Outcome = "upstream_error"
	OutcomeUpstreamTimeout     Outcome = "upstream_timeout"
	OutcomeUpstreamIdleTimeout Outcome = "upstream_idle_timeout"
	OutcomeStreamAborted       Outcome = "stream_aborted"
	OutcomeClientCanceled      Outcome = "client_canceled"
	OutcomeDownstreamWriteErr  Outcome = "downstream_write_error"
)

// Result 记录单次转发的结构化结果，供访问摘要日志、指标和后续熔断器消费。
type Result struct {
	StatusCode int
	Stream     bool
	Outcome    Outcome
	TTFC       time.Duration // 首有效内容耗时（仅 SSE 且观察到非空内容时 > 0）
	BytesSent  int64
}

type copyStats struct {
	bytesSent int64
	ttfc      time.Duration
	seenDone  bool
	writeErr  error
	readErr   error
}

// classifyOutcome 按优先级把一次已收到响应头的转发归类为唯一终止态。
func classifyOutcome(clientCtxErr error, statusCode int, stream bool, stats copyStats) Outcome {
	// 1. 客户端主动断开（最高优先级，不归责上游）
	if clientCtxErr != nil {
		return OutcomeClientCanceled
	}
	// 2. 下游写入失败（如慢客户端写超时 / broken pipe）
	if stats.writeErr != nil {
		return OutcomeDownstreamWriteErr
	}
	// 3. 上游读取出错：区分空闲超时、整体超时、其他上游断连
	if stats.readErr != nil {
		if errors.Is(stats.readErr, ErrUpstreamIdleTimeout) {
			return OutcomeUpstreamIdleTimeout
		}
		if errors.Is(stats.readErr, context.DeadlineExceeded) {
			return OutcomeUpstreamTimeout
		}
		return OutcomeUpstreamError
	}
	// 4. 上游正常 EOF，但 HTTP 200 的 SSE 流从未收到 [DONE] → 中途断流！
	if stream && statusCode == http.StatusOK && !stats.seenDone {
		return OutcomeStreamAborted
	}
	// 5. 上游返回 5xx 视为上游故障（4xx 如参数错/429 不算网关或节点崩溃）
	if statusCode >= http.StatusInternalServerError {
		return OutcomeUpstreamError
	}
	return OutcomeOK
}
