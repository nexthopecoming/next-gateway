package proxy

import (
	"strings"
	"testing"
	"time"
)

// 1. 任意字节拆包 + 中文 UTF-8 跨分片：
// 分别按 1 字节、3 字节、7 字节切分流式数据（中文“你好”每个字占 3 字节，1 字节和 7 字节切分都会把中文劈开），
// 验证跨分片重组后仍能准确识别首个有效内容（TTFC > 0）以及最终的 [DONE] 标记。
func TestSSEInspectorArbitraryChunksAndUTF8(t *testing.T) {
	payload := ": keepalive\n\n" +
		"data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n" +
		"data: {\"choices\":[{\"delta\":{\"content\":\"你好，世界\"}}]}\n\n" +
		"data: {\"choices\":[{\"delta\":{\"content\":\"继续输出\"}}]}\n\n" +
		"data: [DONE]\n\n"

	for _, step := range []int{1, 3, 7, len(payload)} {
		// 将 start 设为 1ms 前，保证首次命中有效内容时 time.Since(start) 严格大于 0。
		inspector := newSSEInspector(time.Now().Add(-time.Millisecond))
		raw := []byte(payload)
		for i := 0; i < len(raw); i += step {
			end := min(i+step, len(raw))
			inspector.Feed(raw[i:end])
		}
		inspector.Finish()

		if !inspector.hasContent {
			t.Fatalf("step=%d: 期望识别到有效文本内容，实际 hasContent=false", step)
		}
		if inspector.ttfc <= 0 {
			t.Fatalf("step=%d: 期望记录正数 TTFC，实际 ttfc=%v", step, inspector.ttfc)
		}
		if !inspector.seenDone {
			t.Fatalf("step=%d: 期望识别到 [DONE] 结束标记，实际 seenDone=false", step)
		}
	}
}

// 2. 心跳注释与空 role 事件不计入 TTFC：
// 真实大模型流式响应常先发心跳注释或仅含 role 的空增量包，这些不能算首字延迟。
func TestSSEInspectorIgnoresHeartbeatAndEmptyRole(t *testing.T) {
	inspector := newSSEInspector(time.Now().Add(-time.Millisecond))

	// 只喂入心跳注释、其他 SSE 字段以及仅含 role（content 为空）的事件。
	inspector.Feed([]byte(": keepalive\n\n"))
	inspector.Feed([]byte("event: ping\nid: 1\n\n"))
	inspector.Feed([]byte("data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"\"}}]}\n\n"))
	inspector.Feed([]byte("data: [DONE]\n\n"))
	inspector.Finish()

	if inspector.hasContent {
		t.Fatal("心跳与空 role 不应标记为有效内容")
	}
	if inspector.ttfc != 0 {
		t.Fatalf("无有效内容时 TTFC 应保持为 0，实际=%v", inspector.ttfc)
	}
	if !inspector.seenDone {
		t.Fatal("期望识别到 [DONE] 标记")
	}
}

// 3. 异常 EOF（HTTP 200 后中途断流，缺少 [DONE]）：
// 即使已经吐出部分内容，只要在收到 [DONE] 前结束，seenDone 必须为 false，
// 供上层将其归类为 stream_aborted 而非成功。
func TestSSEInspectorAbortedWithoutDone(t *testing.T) {
	inspector := newSSEInspector(time.Now().Add(-time.Millisecond))

	inspector.Feed([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"只说了一半\"}}]}\n\n"))
	// 模拟上游进程崩溃/断流：未发送 data: [DONE] 直接 EOF。
	inspector.Finish()

	if !inspector.hasContent || inspector.ttfc <= 0 {
		t.Fatalf("期望已记录首个有效内容，实际 hasContent=%v ttfc=%v", inspector.hasContent, inspector.ttfc)
	}
	if inspector.seenDone {
		t.Fatal("缺少 [DONE] 时 seenDone 必须为 false")
	}
}

// 4. 多行 data: 字段 + Windows CRLF (\r\n) 换行 + reasoning_content：
// 按 SSE 规范，同一事件内的多条 data: 行应用 '\n' 拼接后整体解析；
// 同时验证推理模型常见的 reasoning_content 也能触发首有效内容计时。
func TestSSEInspectorMultilineDataAndCRLF(t *testing.T) {
	inspector := newSSEInspector(time.Now().Add(-time.Millisecond))

	// 将一段合法 JSON 拆成两条 data: 行，并使用 \r\n 换行。
	multilineEvent := "data: {\"choices\":[{\"delta\":{\r\n" +
		"data: \"reasoning_content\":\"先思考一下\"}}]}\r\n" +
		"\r\n" +
		"data: [DONE]" // 故意省略末尾空行，顺带验证 Finish() 的兜底处理

	inspector.Feed([]byte(multilineEvent))
	inspector.Finish()

	if !inspector.hasContent || inspector.ttfc <= 0 {
		t.Fatalf("多行 data: + CRLF 未识别到有效内容: hasContent=%v ttfc=%v", inspector.hasContent, inspector.ttfc)
	}
	if !inspector.seenDone {
		t.Fatal("Finish() 应兜底识别末尾缺空行的 [DONE]")
	}
}

// 5. 超长行与超长事件护栏（防 OOM）：
// 模拟上游输出 100KiB 无换行超长垃圾行（超过 64KiB 单行上限），
// 验证旁路缓冲区不会无限膨胀，且遇到换行后后续正常事件能自动恢复解析。
func TestSSEInspectorOversizedLineGuardAndRecovery(t *testing.T) {
	inspector := newSSEInspector(time.Now().Add(-time.Millisecond))

	// 构造 100KiB 超长行并分两块喂入，触发 lineTooLong 保护分支。
	huge := []byte("data: " + strings.Repeat("x", 100*1024))
	inspector.Feed(huge[:50*1024])
	inspector.Feed(huge[50*1024:])
	// 确认超长行已被截断丢弃，lineBuf 不会继续膨胀到 100KiB。
	if len(inspector.lineBuf) != 0 || !inspector.lineTooLong {
		t.Fatalf("超长行未触发丢弃保护: len(lineBuf)=%d lineTooLong=%v", len(inspector.lineBuf), inspector.lineTooLong)
	}

	// 补上超长行的结束换行符和空行，再紧接着发送正常内容与 [DONE]。
	inspector.Feed([]byte("\n\n"))
	inspector.Feed([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"恢复正常\"}}]}\n\n"))
	inspector.Feed([]byte("data: [DONE]\n\n"))
	inspector.Finish()

	if !inspector.hasContent || inspector.ttfc <= 0 {
		t.Fatalf("超长行之后未能恢复解析有效内容: hasContent=%v ttfc=%v", inspector.hasContent, inspector.ttfc)
	}
	if !inspector.seenDone {
		t.Fatal("超长行之后未能恢复识别 [DONE]")
	}
}
