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
	log      *zap.Logger
	http     *http.Server
	listener net.Listener
	ready    atomic.Bool
	errCh    chan error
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

// Start 开始监听并返回监听错误；运行期错误通过 Err 上报。
func (s *Server) Start() error {
	ln, err := net.Listen("tcp", s.http.Addr)
	if err != nil {
		return fmt.Errorf("监听 %s 失败: %w", s.http.Addr, err)
	}
	s.listener = ln
	s.ready.Store(true)

	s.log.Info("http server started",
		zap.String("addr", ln.Addr().String()),
	)

	go func() {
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

// Shutdown 优雅关闭：停止接收新连接，等待存量请求完成或 ctx 超时。
func (s *Server) Shutdown(ctx context.Context) error {
	s.ready.Store(false)
	s.log.Info("http server shutting down")
	if err := s.http.Shutdown(ctx); err != nil {
		return errors.Join(fmt.Errorf("优雅关闭失败: %w", err), s.http.Close())
	}
	return nil
}
