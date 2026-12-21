package main

import (
	"errors"
	"io"
	"log"
	"net/http"
)

var errNotImplemented = errors.New("请完成 copyStream 的 TODO")

func copyStream(dst http.ResponseWriter, src io.Reader) error {
	// TODO 1：从 bufferPool 获取一个数组指针，确保所有退出路径都会归还它。
	buf := bufferPool.Get().(*[bufferSize]byte)

	defer bufferPool.Put(buf)
	// TODO 2：准备刷新响应的工具，可参考 mock/main.go 的 ResponseController。
	bufs := buf[:]

	controller := http.NewResponseController(dst)
	// TODO 3：循环读取 src，记录本次读取的字节数和错误。

	for {
		n, err := src.Read(bufs)

		if n > 0 {
			_, writeErr := dst.Write(bufs[:n])
			if writeErr != nil {
				return writeErr
			}

			if flushErr := controller.Flush(); flushErr != nil {
				return flushErr
			}
		}

		if err == io.EOF {
			break
		}

		if err != nil {
			return err
		}
	}

	// TODO 4：有数据时只写入有效部分并刷新。写入或刷新失败就返回错误。

	// TODO 5：处理完本次数据后再判断读取错误。EOF 正常结束，其余错误返回给调用方。

	return nil
}

func proxyChat(w http.ResponseWriter, r *http.Request) {
	req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, "http://127.0.0.1:9090/chat", nil)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		if r.Context().Err() == nil {
			http.Error(w, "无法连接 Mock 模型服务", http.StatusBadGateway)
		}
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		http.Error(w, resp.Status, http.StatusBadGateway)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	err = copyStream(w, resp.Body)
	if errors.Is(err, errNotImplemented) {
		w.Header().Del("Content-Type")
		http.Error(w, err.Error(), http.StatusNotImplemented)
	} else if err != nil && r.Context().Err() == nil {
		// 可能已经发送了响应头，避免往 SSE 数据中追加错误文本。
		log.Printf("流式转发中断 %v", err)
	}
}
