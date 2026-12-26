// Package server 管理 HTTP 服务的生命周期：启动、监听错误上报与优雅关闭。
package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"sync/atomic"

	"go.uber.org/zap"

	"github.com/nexthopecoming/next-gateway/internal/config"
)

// Server 封装 http.Server 与监听状态。
type Server struct {
	log      *zap.Logger  // 服务生命周期日志记录器
	http     *http.Server // 底层标准库 HTTP Server
	listener net.Listener // 已绑定的 TCP 监听器（Start 后生效）
	ready    atomic.Bool  // 就绪状态标志：开始监听后为 true，开始 Shutdown 时立刻置为 false 摘流
	errCh    chan error   // 上报 Serve 后台协程非正常退出错误的缓冲通道
}

// New 创建 HTTP 服务，此时尚未开始监听。
func New(cfg config.Server, log *zap.Logger, handler http.Handler) *Server {
	logger := log.Named("http")
	s := &Server{
		log:   logger,
		errCh: make(chan error, 1),
	}
	s.http = &http.Server{
		Addr:              net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port)),
		Handler:           handler,
		ReadTimeout:       cfg.ReadTimeout,
		ReadHeaderTimeout: cfg.ReadHeaderTimeout,
		WriteTimeout:      cfg.WriteTimeout,
		IdleTimeout:       cfg.IdleTimeout,
		MaxHeaderBytes:    cfg.MaxHeaderBytes,
		// 把 net/http 内部错误接入 zap，避免直接输出到标准错误。
		ErrorLog: zap.NewStdLog(logger),
	}
	return s
}

// Ready 报告服务是否就绪（已开始监听且未开始关闭）。
func (s *Server) Ready() bool {
	return s.ready.Load()
}

// Start 同步绑定端口并返回监听错误；绑定成功后启动后台 Serve 协程，运行期错误通过 Err 上报。
func (s *Server) Start() error {
	ln, err := net.Listen("tcp", s.http.Addr)
	if err != nil {
		return fmt.Errorf("监听 %s 失败: %w", s.http.Addr, err)
	}

	s.listener = ln
	// 端口监听成功后立刻标记就绪，/readyz 开始返回 200。
	s.ready.Store(true)

	s.log.Info("http server started",
		zap.String("addr", ln.Addr().String()),
	)

	go func() {
		// 正常 Shutdown/Close 会返回 http.ErrServerClosed，不视为异常错误。
		if err := s.http.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.errCh <- err
		}
	}()

	return nil
}

// Err 返回运行期错误（监听成功后 Serve 返回的非正常错误）。
func (s *Server) Err() <-chan error {
	return s.errCh
}

// Addr 返回实际监听地址，便于测试或日志使用。
func (s *Server) Addr() string {
	if s.listener != nil {
		return s.listener.Addr().String()
	}
	return s.http.Addr
}

// Shutdown 优雅关闭：
// 1. 先撤销就绪状态（/readyz 立刻返回 503），通知负载均衡摘流；
// 2. 调用 http.Server.Shutdown 停止接收新连接，等待存量请求（含长 SSE）在 ctx 期限内排空；
// 3. 若排空超时，Shutdown 仅返回错误不会强断活跃连接，因此必须再调用 Close 强制关闭连接触发请求取消。
func (s *Server) Shutdown(ctx context.Context) error {
	s.ready.Store(false)
	s.log.Info("http server shutting down")

	if err := s.http.Shutdown(ctx); err != nil {
		return errors.Join(fmt.Errorf("优雅关闭失败: %w", err), s.http.Close())
	}
	return nil
}
