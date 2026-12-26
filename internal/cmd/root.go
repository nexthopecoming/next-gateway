// Package cmd 定义 cobra 命令树与进程入口逻辑。
package cmd

import (
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/spf13/cobra"

	"github.com/nexthopecoming/next-gateway/internal/app"
	"github.com/nexthopecoming/next-gateway/internal/config"
	"github.com/nexthopecoming/next-gateway/internal/version"
)

// configFile 由 --config/-c 指定。
var configFile string

// Execute 执行根命令。
func Execute() error {
	return newRootCmd().Execute()
}

// newRootCmd 返回cobra可执行命令
func newRootCmd() *cobra.Command {
	root := &cobra.Command{
		Use:           "next-gateway",
		Short:         "Next Gateway 是一个面向大模型服务的 AI 网关",
		Long:          "Next Gateway 是一个面向大模型服务的 AI 网关，提供统一接入、协议适配与流量治理能力。",
		Version:       version.String(),
		SilenceUsage:  true,
		SilenceErrors: true,
		// 不带子命令时默认启动服务。
		RunE: runServer,
	}
	root.SetVersionTemplate("{{.Version}}\n")

	// 持久化 flag 名与配置键保持一致，viper 自动完成覆盖（flag > env > file > default）。
	pf := root.PersistentFlags()
	pf.StringVarP(&configFile, "config", "c", "", "配置文件路径（默认依次查找 ./configs/config.yaml 等位置，可用 "+config.EnvConfigFile+" 指定）")
	pf.String("app.env", "", "运行环境：dev|staging|prod")
	pf.Bool("app.debug", false, "开启调试模式")
	pf.String("log.level", "", "日志级别：debug|info|warn|error")
	pf.String("log.format", "", "日志格式：json|console")
	pf.Int("server.port", 0, "HTTP 监听端口")

	root.AddCommand(newVersionCmd())
	return root
}

// runServer 加载配置、装配应用并进入阻塞运行，收到 SIGINT/SIGTERM 后优雅退出。
func runServer(cmd *cobra.Command, _ []string) error {
	// 1. 按「命令行参数 > 环境变量 > YAML > 默认值」加载并校验配置。
	cfg, err := config.Load(configFile, cmd.Flags())
	if err != nil {
		return err
	}

	// 2. 显式装配日志、连接池、调度器、网关与 HTTP 服务。
	a, err := app.New(cfg)
	if err != nil {
		return err
	}

	// 3. 监听系统中断与终止信号，触发 ctx 取消以启动优雅停机流程。
	ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	return a.Run(ctx)
}

// newVersionCmd 构建 `next-gateway version` 子命令，打印构建期注入的详细版本信息。
func newVersionCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "version",
		Short: "输出构建版本信息",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			info := version.Get()
			_, err := fmt.Fprintf(cmd.OutOrStdout(),
				"version:    %s\ncommit:     %s\nbuild date: %s\ngo:         %s\nplatform:   %s/%s\n",
				info.Version, info.Commit, info.Date, info.GoVersion, info.OS, info.Arch,
			)
			return err
		},
	}
}
