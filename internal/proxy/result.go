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
	StatusCode int           // 返回给客户端的 HTTP 状态码
	Stream     bool          // 是否为 text/event-stream 流式响应
	Outcome    Outcome       // 归一化后的最终终止态（区分 ok / 断流 / 各类超时与取消）
	TTFC       time.Duration // 首有效内容耗时（仅 SSE 且观察到非空内容时 > 0）
	BytesSent  int64         // 成功写给客户端的响应体总字节数
}

// copyStats 汇总单次 copyBody 转发过程的内部统计与错误，供 classifyOutcome 归类。
type copyStats struct {
	bytesSent int64         // 实际成功写出到下游的字节数
	ttfc      time.Duration // SSE 旁路观察到的首有效内容耗时
	seenDone  bool          // SSE 流中是否观察到 data: [DONE] 正常结束标记
	writeErr  error         // 下游写或 Flush 失败错误（如写超时 / broken pipe）
	readErr   error         // 上游读取失败错误（如读空闲超时 / 连接重置）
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
