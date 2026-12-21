package main

import (
	"bytes"
	"io"
	"net/http"
	"testing"
)

// 只暴露 Read，避免 io.CopyBuffer 走 bytes.Reader.WriteTo 绕过缓冲区。
type benchSource struct{ r bytes.Reader }

func (s *benchSource) Read(p []byte) (int, error) {
	return s.r.Read(p[:min(len(p), 1024)]) // 模拟每次最多收到 1 KiB
}

// 统计写入和刷新，不计入网络等待或响应体保存成本。
type benchSink struct {
	written, flushes int
}

func (*benchSink) Header() http.Header { return nil }
func (*benchSink) WriteHeader(int)     {}
func (w *benchSink) Flush()            { w.flushes++ }
func (w *benchSink) Write(p []byte) (int, error) {
	w.written += len(p)
	return len(p), nil
}

// A 与 copyStream 保持相同的读写顺序，每次单独分配缓冲区。
func copyFresh(dst http.ResponseWriter, src io.Reader) error {
	buf := make([]byte, bufferSize)
	controller := http.NewResponseController(dst)
	for {
		n, err := src.Read(buf)
		if n > 0 {
			if _, writeErr := dst.Write(buf[:n]); writeErr != nil {
				return writeErr
			}
			if flushErr := controller.Flush(); flushErr != nil {
				return flushErr
			}
		}
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

// C 让标准库复制时也在每次写入后刷新。
type flushWriter struct {
	dst        http.ResponseWriter
	controller *http.ResponseController
}

func (w *flushWriter) Write(p []byte) (int, error) {
	n, err := w.dst.Write(p)
	if err != nil {
		return n, err
	}
	return n, w.controller.Flush()
}

func copyStandard(dst http.ResponseWriter, src io.Reader) error {
	buf := bufferPool.Get().(*[bufferSize]byte)
	defer bufferPool.Put(buf)
	w := &flushWriter{dst, http.NewResponseController(dst)}
	_, err := io.CopyBuffer(w, src, buf[:])
	return err
}

func BenchmarkStream(b *testing.B) {
	payload := bytes.Repeat([]byte("data: hi\n\n"), 6553) // 65530 字节，最后一次读不满
	for _, tc := range []struct {
		name string
		run  func(http.ResponseWriter, io.Reader) error
	}{
		{"Fresh", copyFresh},
		{"Pool", copyStream}, // B 直接调用你写的函数
		{"CopyBufferPool", copyStandard},
	} {
		b.Run(tc.name, func(b *testing.B) {
			var src benchSource
			var dst benchSink
			b.ReportAllocs()
			b.SetBytes(int64(len(payload)))
			for b.Loop() {
				src.r.Reset(payload)
				dst = benchSink{}
				if err := tc.run(&dst, &src); err != nil {
					b.Fatal(err)
				}
				if dst.written != len(payload) || dst.flushes != (len(payload)+1023)/1024 {
					b.Fatalf("written=%d flushes=%d", dst.written, dst.flushes)
				}
			}
		})
	}
}
