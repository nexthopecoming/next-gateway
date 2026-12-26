// Package logger 基于 zap 提供显式构造与关闭的日志实例。
package logger

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"syscall"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/nexthopecoming/next-gateway/internal/config"
)

// New 根据配置创建 logger，返回的 cleanup 用于在退出时关闭文件句柄。
func New(cfg config.Log) (*zap.Logger, func() error, error) {
	var level zapcore.Level
	if err := level.Set(strings.ToLower(cfg.Level)); err != nil {
		return nil, nil, fmt.Errorf("日志级别非法 %q: %w", cfg.Level, err)
	}

	encCfg := zap.NewProductionEncoderConfig()
	encCfg.TimeKey = "time"
	encCfg.EncodeTime = zapcore.ISO8601TimeEncoder
	encCfg.EncodeDuration = zapcore.StringDurationEncoder
	encCfg.EncodeLevel = zapcore.LowercaseLevelEncoder

	var encoder zapcore.Encoder
	switch strings.ToLower(cfg.Format) {
	case "json", "":
		encoder = zapcore.NewJSONEncoder(encCfg)
	case "console":
		encCfg.EncodeLevel = zapcore.CapitalLevelEncoder
		encoder = zapcore.NewConsoleEncoder(encCfg)
	default:
		return nil, nil, fmt.Errorf("日志格式非法 %q（可选 json|console）", cfg.Format)
	}

	sink, cleanup, err := openSink(cfg.Output)
	if err != nil {
		return nil, nil, err
	}

	core := zapcore.NewCore(encoder, sink, level)
	// Error 及以上级别自动附带堆栈，便于快速定位 5xx 或 panic 根因。
	opts := []zap.Option{zap.AddStacktrace(zapcore.ErrorLevel)}
	if cfg.Caller {
		opts = append(opts, zap.AddCaller())
	}

	log := zap.New(core, opts...)
	return log, func() error {
		syncErr := log.Sync()
		// 在部分终端/容器环境下，对 stdout/stderr 调用 fsync 会返回 EINVAL 或 ENOTTY，属于正常现象可忽略。
		if errors.Is(syncErr, syscall.EINVAL) || errors.Is(syncErr, syscall.ENOTTY) {
			syncErr = nil
		}
		return errors.Join(syncErr, cleanup())
	}, nil
}

// openSink 打开日志输出目标：stdout | stderr | 文件路径。
func openSink(output string) (zapcore.WriteSyncer, func() error, error) {
	noop := func() error { return nil }
	switch strings.ToLower(strings.TrimSpace(output)) {
	case "", "stdout":
		return zapcore.AddSync(os.Stdout), noop, nil
	case "stderr":
		return zapcore.AddSync(os.Stderr), noop, nil
	default:
		f, err := os.OpenFile(output, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			return nil, nil, fmt.Errorf("打开日志文件 %q 失败: %w", output, err)
		}
		return zapcore.AddSync(f), f.Close, nil
	}
}
