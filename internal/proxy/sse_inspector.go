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
	start        time.Time
	lineBuf      []byte
	lineTooLong  bool
	dataLines    []string
	eventBytes   int
	eventTooLong bool

	seenDone   bool
	hasContent bool
	ttfc       time.Duration
}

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

	// 空 4：反序列化出 choices[].delta.content / reasoning_content，
	// 只要任意一个非空，就设置 s.hasContent = true 和 s.ttfc = time.Since(s.start)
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
