package main

import (
	"flag"
	"fmt"
	"log"
	"net/http"
	"sync"
)

const bufferSize = 32 * 1024

// TODO 1：定义 Buffer Pool
var bufferPool = sync.Pool{
	New: func() any {
		// 创建一个固定长度的字节数组指针
		return new([bufferSize]byte)
	},
}

func process() {
	// TODO 2：获取 Buffer

	buf := bufferPool.Get().(*[bufferSize]byte)

	// TODO 3：使用 defer 归还 Buffer

	defer bufferPool.Put(buf)

	// TODO 4：将数组指针转换为切片

	bufs := buf[:]

	// TODO 5：使用 copy 写入 Hello Gateway

	n := copy(bufs, []byte("Hello Gateway"))

	// TODO 6：只打印实际写入的数据

	fmt.Println("buffered string: ", string(bufs[:n]))
}

func main() {
	demo := flag.Bool("pool-demo", false, "运行 Buffer 复用实验")
	flag.Parse()
	if *demo {
		for i := 0; i < 5; i++ {
			process()
		}
		return
	}

	http.HandleFunc("GET /chat", proxyChat)
	log.Print("启动 SSE 代理 http://127.0.0.1:8080/chat")
	log.Fatal(http.ListenAndServe("127.0.0.1:8080", nil))
}
