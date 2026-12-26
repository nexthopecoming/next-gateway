// 进程入口：仅负责调用 cmd.Execute 并按退出码返回，业务逻辑全部收口在 internal/ 中。
package main

import (
	"fmt"
	"os"

	"github.com/nexthopecoming/next-gateway/internal/cmd"
)

func main() {
	// 执行根命令，若配置校验或服务启动失败则输出错误并以非零状态退出。
	if err := cmd.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}
