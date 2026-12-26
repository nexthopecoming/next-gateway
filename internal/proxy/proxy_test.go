package proxy

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"
)

// 1. 表驱动测试：把 7 种终止态及其优先级全部打穿
func TestClassifyOutcome(t *testing.T) {
	tests := []struct {
		name         string
		clientCtxErr error
		statusCode   int
		stream       bool
		stats        copyStats
		want         Outcome
	}{
		{
			// 最高优先级：客户端已断开，即使同时伴随写报错或读报错，也归因 client_canceled（绝不甩锅上游）
			name:         "client_canceled_overrides_all",
			clientCtxErr: context.Canceled,
			statusCode:   http.StatusOK,
			stream:       true,
			stats:        copyStats{writeErr: errors.New("broken pipe"), readErr: ErrUpstreamIdleTimeout},
			want:         OutcomeClientCanceled,
		},
		{
			name:       "downstream_write_error",
			statusCode: http.StatusOK,
			stream:     true,
			stats:      copyStats{writeErr: errors.New("i/o timeout")},
			want:       OutcomeDownstreamWriteErr,
		},
		{
			name:       "upstream_idle_timeout",
			statusCode: http.StatusOK,
			stream:     true,
			stats:      copyStats{readErr: ErrUpstreamIdleTimeout},
			want:       OutcomeUpstreamIdleTimeout,
		},
		{
			name:       "upstream_total_timeout",
			statusCode: http.StatusOK,
			stream:     true,
			stats:      copyStats{readErr: context.DeadlineExceeded},
			want:       OutcomeUpstreamTimeout,
		},
		{
			name:       "upstream_read_error",
			statusCode: http.StatusOK,
			stream:     true,
			stats:      copyStats{readErr: errors.New("connection reset by peer")},
			want:       OutcomeUpstreamError,
		},
		{
			// 经典“假 200”：HTTP 200 的 SSE 正常 EOF 但缺少 [DONE] → stream_aborted
			name:       "sse_200_eof_without_done_is_aborted",
			statusCode: http.StatusOK,
			stream:     true,
			stats:      copyStats{seenDone: false},
			want:       OutcomeStreamAborted,
		},
		{
			name:       "sse_200_with_done_is_ok",
			statusCode: http.StatusOK,
			stream:     true,
			stats:      copyStats{seenDone: true},
			want:       OutcomeOK,
		},
		{
			name:       "upstream_5xx_is_upstream_error",
			statusCode: http.StatusBadGateway,
			stream:     false,
			stats:      copyStats{},
			want:       OutcomeUpstreamError,
		},
		{
			// 4xx（如 429 限流 / 400 参数错）不算节点崩溃故障
			name:       "upstream_429_is_ok",
			statusCode: http.StatusTooManyRequests,
			stream:     false,
			stats:      copyStats{},
			want:       OutcomeOK,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := classifyOutcome(tc.clientCtxErr, tc.statusCode, tc.stream, tc.stats)
			if got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}

// 轻量无开销 ResponseWriter，排除网络噪声，纯粹衡量 copyBody + sync.Pool + sseInspector 的内存分配。
type discardResponseWriter struct {
	header http.Header
}

func (d *discardResponseWriter) Header() http.Header         { return d.header }
func (d *discardResponseWriter) Write(p []byte) (int, error) { return len(p), nil }
func (d *discardResponseWriter) WriteHeader(int)             {}
func (d *discardResponseWriter) Flush()                      {}

// 2. 微基准：对比普通转发（纯 sync.Pool）vs 带 sseInspector 的 SSE 转发（30 个分片 + [DONE]）
func BenchmarkCopyBody(b *testing.B) {
	// 构造一段模拟真实大模型的 30 个 SSE 事件流（含心跳、空 role、30 段文本、[DONE]）
	var sb strings.Builder
	sb.WriteString(": keepalive\n\n")
	sb.WriteString("data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n")
	for range 30 {
		sb.WriteString("data: {\"choices\":[{\"delta\":{\"content\":\"测试流式输出内容\"}}]}\n\n")
	}
	sb.WriteString("data: [DONE]\n\n")
	payload := []byte(sb.String())

	dst := &discardResponseWriter{header: make(http.Header)}
	noopCancel := func() {}

	b.Run("plain_with_pool", func(b *testing.B) {
		var reader bytes.Reader
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			reader.Reset(payload)
			stats := copyBody(dst, &reader, false, time.Now(), 0, 0, noopCancel)
			if stats.readErr != nil || stats.writeErr != nil {
				b.Fatal(stats.readErr, stats.writeErr)
			}
		}
	})

	b.Run("sse_with_inspector", func(b *testing.B) {
		var reader bytes.Reader
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			reader.Reset(payload)
			stats := copyBody(dst, &reader, true, time.Now(), 0, 0, noopCancel)
			if stats.readErr != nil || stats.writeErr != nil || !stats.seenDone {
				b.Fatalf("unexpected stats: %+v", stats)
			}
		}
	})
}

// 3. 验证 Proxy 函数选项：默认值、显式零值覆盖、自定义连接池参数与非法负数拦截
func TestNewWithOptions(t *testing.T) {
	p, err := New(nil,
		WithMaxIdleConns(128),
		WithMaxIdleConnsPerHost(32),
		WithResponseHeaderTimeout(0), // 显式传 0 覆盖默认 30s，表示不限制响应头超时
		nil,
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	defer p.CloseIdleConnections()

	if p.transport.MaxIdleConns != 128 || p.transport.MaxIdleConnsPerHost != 32 || p.transport.ResponseHeaderTimeout != 0 {
		t.Fatalf("options not applied: maxIdle=%d perHost=%d headerTimeout=%v",
			p.transport.MaxIdleConns, p.transport.MaxIdleConnsPerHost, p.transport.ResponseHeaderTimeout)
	}

	if _, err := New(nil, WithResponseHeaderTimeout(-time.Second)); err == nil {
		t.Fatal("expected negative response header timeout to fail")
	}
}
