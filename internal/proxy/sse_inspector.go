package proxy

import (
	"bytes"
	"encoding/json"
	"strings"
	"time"
)

const (
	maxInspectLineBytes  = 64 * 1024  // 单行上限，防无换行符的超大行撑爆内存
	maxInspectEventBytes = 128 * 1024 // 单事件累计上限，防大量短行堆满内存
)

// sseInspector 旁路解析 SSE 流，不阻塞也不篡改转发字节。
type sseInspector struct {
	start        time.Time // 请求开始时间，用于计算 TTFC
	lineBuf      []byte    // 暂存跨 TCP 分片的未完整单行字节（上限 maxInspectLineBytes）
	lineTooLong  bool      // 当前行已超限时置为 true，丢弃至下一个 '\n' 后恢复
	dataLines    []string  // 当前 SSE 事件内累积的多行 data: 负载
	eventBytes   int       // 当前事件累计字节数（上限 maxInspectEventBytes）
	eventTooLong bool      // 当前事件已超限时置为 true，放弃本次事件解析防 OOM

	seenDone   bool          // 是否观察到 data: [DONE] 结束事件
	hasContent bool          // 是否已观察到首个非空文本/思考内容（命中后跳过后续 JSON 解析）
	ttfc       time.Duration // 首个非空内容到达耗时（未命中时保持 0）
}

// newSSEInspector 为单次流式请求创建独立的旁路解析器，start 为请求入口时间（用于计算 TTFC）。
func newSSEInspector(start time.Time) *sseInspector {
	return &sseInspector{start: start}
}

// Feed 喂入一次 Read 拿到的任意分片（可能半行、可能跨多个事件）
func (s *sseInspector) Feed(chunk []byte) {
	rest := chunk
	for len(rest) > 0 {
		nl := bytes.IndexByte(rest, '\n')
		if nl < 0 {
			// 没有换行符：先暂存进 lineBuf（注意检查 maxInspectLineBytes 上限）
			if !s.lineTooLong {
				if len(s.lineBuf)+len(rest) > maxInspectLineBytes {
					s.lineBuf = s.lineBuf[:0]
					s.lineTooLong = true
				} else {
					s.lineBuf = append(s.lineBuf, rest...)
				}
			}
			return
		}

		part := rest[:nl]
		rest = rest[nl+1:]

		if s.lineTooLong {
			s.lineTooLong = false
			continue
		}

		var line []byte
		if len(s.lineBuf) > 0 {
			if len(s.lineBuf)+len(part) > maxInspectLineBytes {
				s.lineBuf = s.lineBuf[:0]
				continue
			}
			s.lineBuf = append(s.lineBuf, part...)
			line = s.lineBuf
		} else {
			if len(part) > maxInspectLineBytes {
				continue
			}
			line = part
		}

		// 去掉可能存在的 Windows 换行符尾部 '\r'，调用 s.handleLine(line)，并把 s.lineBuf 长度重置为 0
		line = bytes.TrimSuffix(line, []byte{'\r'})
		s.handleLine(line)
		s.lineBuf = s.lineBuf[:0]
	}
}

// Finish 在上游 EOF 时调用，兜底处理末尾缺少空行的最后一条事件
func (s *sseInspector) Finish() {
	if len(s.lineBuf) > 0 && !s.lineTooLong {
		s.handleLine(bytes.TrimSuffix(s.lineBuf, []byte{'\r'}))
		s.lineBuf = s.lineBuf[:0]
	}
	if len(s.dataLines) > 0 {
		s.flushEvent()
	}
}

// handleLine 处理已剥离换行符的完整单行 SSE 文本：
// 空行触发事件提交，冒号行视为心跳注释忽略，data: 行累积进当前事件负载并受总字节上限保护。
func (s *sseInspector) handleLine(line []byte) {
	// 空行代表一条 SSE 事件结束 → 调用 s.flushEvent() 返回
	if len(line) == 0 {
		s.flushEvent()
		return
	}

	// 心跳注释行（以 ':' 开头），直接忽略，不计入 TTFC
	if line[0] == ':' {
		return
	}

	// 只关心 data: 字段
	payload, ok := bytes.CutPrefix(line, []byte("data:"))
	if !ok {
		return
	}
	// 按 SSE 规范，data: 后面最多剥离一个前导空格
	payload = bytes.TrimPrefix(payload, []byte(" "))

	if s.eventTooLong {
		return
	}

	if s.eventBytes+len(payload) > maxInspectEventBytes {
		s.eventTooLong = true
		s.dataLines = s.dataLines[:0]
		s.eventBytes = 0
		return
	}
	s.dataLines = append(s.dataLines, string(payload))
	s.eventBytes += len(payload)
}

// flushEvent 提交一条完整 SSE 事件：识别 [DONE] 结束标记，或在尚未命中正文前解析首个非空内容打卡 TTFC。
func (s *sseInspector) flushEvent() {
	defer func() {
		s.dataLines = s.dataLines[:0]
		s.eventBytes = 0
		s.eventTooLong = false
	}()

	if s.eventTooLong || len(s.dataLines) == 0 {
		return
	}

	// 按 SSE 规范，同一事件内的多行 data: 用 '\n' 拼接
	data := strings.Join(s.dataLines, "\n")

	// 如果是 "[DONE]"，标记 s.seenDone = true 并返回
	if data == "[DONE]" {
		s.seenDone = true
		return
	}

	// 已经拿到首个有效内容后，后续分片不再做 JSON 反序列化，节省 CPU！
	if s.hasContent {
		return
	}

	// 仅在首次命中前反序列化 choices[].delta.content / reasoning_content，
	// 任意一个非空即打卡记录 TTFC，后续分片全部跳过 JSON 解析以压低 CPU/GC 开销。
	var chunk struct {
		Choices []struct {
			Delta struct {
				Content          string `json:"content"`
				ReasoningContent string `json:"reasoning_content"`
			} `json:"delta"`
		} `json:"choices"`
	}
	if err := json.Unmarshal([]byte(data), &chunk); err != nil {
		return
	}

	for _, ch := range chunk.Choices {
		if ch.Delta.Content != "" || ch.Delta.ReasoningContent != "" {
			s.hasContent = true
			s.ttfc = time.Since(s.start)
			return
		}
	}
}
