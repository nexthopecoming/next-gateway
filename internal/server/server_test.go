package server_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/nexthopecoming/next-gateway/internal/config"
	"github.com/nexthopecoming/next-gateway/internal/server"
	"go.uber.org/zap"
)

func TestShutdownTimeoutCancelsActiveRequest(t *testing.T) {
	entered := make(chan struct{})
	canceled := make(chan struct{})
	cfg := config.Default().Server
	cfg.Host = "127.0.0.1"
	cfg.Port = 0
	s := server.New(cfg, zap.NewNop(), http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		<-r.Context().Done()
		close(canceled)
	}))
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	requestCtx, cancelRequest := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancelRequest()
	done := make(chan struct{})
	go func() {
		defer close(done)
		req, _ := http.NewRequestWithContext(requestCtx, "GET", "http://"+s.Addr(), nil)
		res, err := http.DefaultClient.Do(req)
		if err == nil {
			res.Body.Close()
		}
	}()
	select {
	case <-entered:
	case <-requestCtx.Done():
		t.Fatal("request not started")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := s.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected shutdown deadline: %v", err)
	}
	if s.Ready() {
		t.Fatal("server remained ready")
	}
	select {
	case <-canceled:
	case <-time.After(time.Second):
		t.Fatal("active request not canceled by forced close")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("client still blocked")
	}
}

func TestShutdownDrainsActiveRequest(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	cfg := config.Default().Server
	cfg.Host = "127.0.0.1"
	cfg.Port = 0
	s := server.New(cfg, zap.NewNop(), http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		select {
		case <-release:
			_, _ = io.WriteString(w, "complete")
		case <-r.Context().Done():
		}
	}))
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	clientResult := make(chan error, 1)
	go func() {
		req, _ := http.NewRequestWithContext(ctx, "GET", "http://"+s.Addr(), nil)
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			clientResult <- err
			return
		}
		defer res.Body.Close()
		body, err := io.ReadAll(res.Body)
		if err == nil && string(body) != "complete" {
			err = errors.New("response interrupted")
		}
		clientResult <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("request not started")
	}
	shutdown := make(chan error, 1)
	go func() { shutdown <- s.Shutdown(ctx) }()
	deadline := time.NewTimer(time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for s.Ready() {
		select {
		case <-ticker.C:
		case <-deadline.C:
			t.Fatal("shutdown did not withdraw readiness")
		}
	}
	select {
	case err := <-shutdown:
		t.Fatalf("returned before request drained: %v", err)
	default:
	}
	close(release)
	if err := <-clientResult; err != nil {
		t.Fatal(err)
	}
	if err := <-shutdown; err != nil {
		t.Fatal(err)
	}
}
