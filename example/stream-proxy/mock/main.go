package main

import (
	"fmt"
	"log"
	"net/http"
	"time"
)

func chat(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	controller := http.NewResponseController(w)
	for _, word := range []string{"你好", "我是", "一个", "AI", "助手"} {
		select {
		case <-r.Context().Done():
			log.Print("客户端取消请求")
			return
		case <-time.After(500 * time.Millisecond):
		}
		if _, err := fmt.Fprintf(w, "data: {\"content\":%q}\n\n", word); err != nil {
			return
		}
		if err := controller.Flush(); err != nil {
			return
		}
	}
	fmt.Fprint(w, "data: [DONE]\n\n")
}

func main() {
	http.HandleFunc("GET /chat", chat)
	log.Fatal(http.ListenAndServe("127.0.0.1:9090", nil))
}
