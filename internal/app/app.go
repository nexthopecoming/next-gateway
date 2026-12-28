// Package app 负责依赖装配与进程生命周期管理（启动、信号响应、优雅退出）。
package app

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"go.uber.org/zap"

	"github.com/nexthopecoming/next-gateway/internal/config"
	"github.com/nexthopecoming/next-gateway/internal/discovery"
	"github.com/nexthopecoming/next-gateway/internal/gateway"
	"github.com/nexthopecoming/next-gateway/internal/logger"
	"github.com/nexthopecoming/next-gateway/internal/proxy"
	"github.com/nexthopecoming/next-gateway/internal/scheduler"
	"github.com/nexthopecoming/next-gateway/internal/server"
	"github.com/nexthopecoming/next-gateway/internal/version"
)

// App 持有全局依赖，是进程内唯一运行的应用实例。
type App struct {
	cfg     *config.Config     // 启动加载并校验通过的完整配置
	log     *zap.Logger        // 全局结构化日志实例
	srv     *server.Server     // HTTP 服务实例，管理监听与优雅关闭
	watcher *discovery.Watcher // 可选的动态服务发现监听协程（静态模式为 nil）
	cleanup func() error       // 退出时统一执行的资源清理函数（关闭空闲连接与日志句柄）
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
	if !cfg.Gateway.Discovery.Etcd.Enabled {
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
				Target: scheduler.TargetSpec{
					BaseURL:                p.BaseURL,
					APIKey:                 p.APIKey,
					Headers:                p.Headers,
					Timeout:                timeout,
					StreamIdleTimeout:      cfg.Gateway.StreamIdleTimeout,
					DownstreamWriteTimeout: cfg.Gateway.DownstreamWriteTimeout,
				},
			})
		}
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

	var watcher *discovery.Watcher
	if etcdCfg := cfg.Gateway.Discovery.Etcd; etcdCfg.Enabled {
		store, err := discovery.NewEtcdStore(etcdCfg.Endpoints, etcdCfg.DialTimeout)
		if err != nil {
			return nil, errors.Join(err, cleanup())
		}

		// 把 etcd client.Close() 串进统一 cleanup（先关 etcd，再关连接池和日志）
		prevCleanup := cleanup
		cleanup = func() error {
			return errors.Join(store.Close(), prevCleanup())
		}

		watcher, err = discovery.NewWatcher(
			store,
			etcdCfg.Prefix,
			registry.Update, // 直接把 Registry.Update 注入给 Watcher！
			discovery.WithDefaultTimeout(cfg.Gateway.RequestTimeout),
			discovery.WithStreamIdleTimeout(cfg.Gateway.StreamIdleTimeout),
			discovery.WithDownstreamWriteTimeout(cfg.Gateway.DownstreamWriteTimeout),
			discovery.WithUpstreamAPIKeys(etcdCfg.UpstreamAPIKeys),
			discovery.WithLogger(log),
		)
		if err != nil {
			return nil, errors.Join(err, cleanup())
		}

		// 启动 HTTP 端口前先做首轮全量对齐：连不上 etcd 直接快速失败，连得上则冷启动零 404
		syncCtx, cancel := context.WithTimeout(context.Background(), etcdCfg.DialTimeout)
		err = watcher.SyncOnce(syncCtx)
		cancel()
		if err != nil {
			return nil, errors.Join(fmt.Errorf("initial etcd sync failed: %w", err), cleanup())
		}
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

	a := &App{cfg: cfg, log: log, watcher: watcher, cleanup: cleanup}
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

	var watchWG sync.WaitGroup
	var cancelWatch context.CancelFunc
	if a.watcher != nil {
		var watchCtx context.Context
		watchCtx, cancelWatch = context.WithCancel(context.Background())
		watchWG.Add(1)
		go func() {
			defer watchWG.Done()
			if err := a.watcher.Run(watchCtx); err != nil && !errors.Is(err, context.Canceled) {
				a.log.Error("discovery watcher stopped unexpectedly", zap.Error(err))
			}
		}()
	}

	var runErr error
	select {
	case <-ctx.Done():
		a.log.Info("shutdown signal received")
	case runErr = <-a.srv.Err():
		a.log.Error("http server stopped unexpectedly", zap.Error(runErr))
	}

	if cancelWatch != nil {
		cancelWatch()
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

	watchWG.Wait()

	a.log.Info("goodbye", zap.String("app", a.cfg.App.Name))
	return errors.Join(runErr, a.cleanup())
}
