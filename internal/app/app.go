// Package app 负责依赖装配与进程生命周期管理（启动、信号响应、优雅退出）。
package app

import (
	"context"
	"errors"
	"fmt"

	"go.uber.org/zap"

	"github.com/nexthopecoming/next-gateway/internal/config"
	"github.com/nexthopecoming/next-gateway/internal/gateway"
	"github.com/nexthopecoming/next-gateway/internal/logger"
	"github.com/nexthopecoming/next-gateway/internal/proxy"
	"github.com/nexthopecoming/next-gateway/internal/scheduler"
	"github.com/nexthopecoming/next-gateway/internal/server"
	"github.com/nexthopecoming/next-gateway/internal/version"
)

// App 持有全局依赖，是进程内唯一运行的应用实例。
type App struct {
	cfg     *config.Config // 启动加载并校验通过的完整配置
	log     *zap.Logger    // 全局结构化日志实例
	srv     *server.Server // HTTP 服务实例，管理监听与优雅关闭
	cleanup func() error   // 退出时统一执行的资源清理函数（关闭空闲连接与日志句柄）
}

// New 初始化日志与 HTTP 服务；后续 provider、缓存、限流器等依赖也在此装配。
func New(cfg *config.Config) (*App, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	log, closeLog, err := logger.New(cfg.Log)
	if err != nil {
		return nil, fmt.Errorf("初始化日志失败: %w", err)
	}

	// 将已启用的 provider 配置拆分为转发目标与调度实例清单。
	var endpoints []scheduler.Endpoint
	for _, p := range cfg.Gateway.Providers {
		if !p.Enabled {
			continue
		}
		timeout := p.Timeout
		if timeout == 0 {
			timeout = cfg.Gateway.RequestTimeout
		}

		endpoints = append(endpoints, scheduler.Endpoint{
			ID:            p.Name,
			Generation:    1,
			Models:        p.Models,
			MaxConcurrent: p.MaxConcurrent,
			Target: scheduler.TargetSpec{BaseURL: p.BaseURL,
				APIKey:                 p.APIKey,
				Headers:                p.Headers,
				Timeout:                timeout,
				StreamIdleTimeout:      cfg.Gateway.StreamIdleTimeout,
				DownstreamWriteTimeout: cfg.Gateway.DownstreamWriteTimeout},
		})
	}

	forwarder, err := proxy.New()
	if err != nil {
		return nil, errors.Join(err, closeLog())
	}
	cleanup := func() error {
		forwarder.CloseIdleConnections()
		return closeLog()
	}

	var strategy scheduler.Strategy
	switch cfg.Gateway.Scheduler {
	case config.SchedulerP2C:
		strategy = scheduler.StrategyP2C
	case config.SchedulerConsistentHash:
		strategy = scheduler.StrategyConsistentHash
	default:
		strategy = scheduler.StrategyRoundRobin
	}

	registry, err := scheduler.NewRegistry(
		strategy,
		endpoints,
		scheduler.WithFallback(cfg.Gateway.DefaultProvider),
		scheduler.WithValidator(func(ep scheduler.Endpoint) error {
			return proxy.ValidateTarget(proxy.Target{
				ID:                     ep.ID,
				BaseURL:                ep.Target.BaseURL,
				APIKey:                 ep.Target.APIKey,
				Headers:                ep.Target.Headers,
				Timeout:                ep.Target.Timeout,
				StreamIdleTimeout:      ep.Target.StreamIdleTimeout,
				DownstreamWriteTimeout: ep.Target.DownstreamWriteTimeout,
			})
		}),
	)
	if err != nil {
		return nil, errors.Join(err, cleanup())
	}

	g, err := gateway.New(
		registry,
		forwarder,
		gateway.WithAPIKeys(cfg.Gateway.APIKeys),
		gateway.WithMaxConcurrent(cfg.Gateway.MaxConcurrent),
		gateway.WithMaxBodyBytes(cfg.Gateway.MaxBodyBytes),
		gateway.WithLogger(log),
	)
	if err != nil {
		return nil, errors.Join(err, cleanup())
	}

	a := &App{cfg: cfg, log: log, cleanup: cleanup}
	// 就绪探针闭包在构造完成且 a.srv 赋值之后才会被首次调用。
	router := server.NewRouter(cfg, log, func() bool { return a.srv.Ready() }, g)
	a.srv = server.New(cfg.Server, log, router)

	return a, nil
}

// Run 启动服务并阻塞，直到 ctx 取消（收到退出信号）或服务异常退出，随后优雅关闭。
func (a *App) Run(ctx context.Context) error {
	a.log.Info("starting "+a.cfg.App.Name,
		zap.String("env", a.cfg.App.Env),
		zap.String("version", version.Get().Version),
	)

	if err := a.srv.Start(); err != nil {
		return errors.Join(err, a.cleanup())
	}

	var runErr error
	select {
	case <-ctx.Done():
		a.log.Info("shutdown signal received")
	case runErr = <-a.srv.Err():
		a.log.Error("http server stopped unexpectedly", zap.Error(runErr))
	}

	// 使用独立 ctx，保证关闭流程不受已取消的 ctx 影响，同时有超时兜底。
	shutdownCtx, cancel := context.WithTimeout(context.Background(), a.cfg.Server.ShutdownTimeout)
	defer cancel()

	if err := a.srv.Shutdown(shutdownCtx); err != nil {
		a.log.Error("graceful shutdown failed", zap.Error(err))
		if runErr == nil {
			runErr = err
		}
	} else {
		a.log.Info("http server stopped")
	}

	a.log.Info("goodbye", zap.String("app", a.cfg.App.Name))
	return errors.Join(runErr, a.cleanup())
}
