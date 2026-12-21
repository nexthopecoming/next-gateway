// Package proxy owns upstream HTTP transports and protocol forwarding.
package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"time"
)

// Target contains static transport settings for one addressable inference endpoint.
type Target struct {
	ID      string
	BaseURL string
	APIKey  string
	Headers map[string]string
	Timeout time.Duration
}

type upstream struct {
	proxy   *httputil.ReverseProxy
	timeout time.Duration
}

// Proxy shares one connection pool across all targets. It is safe for concurrent use.
type Proxy struct {
	transport *http.Transport
	upstreams map[string]upstream
}

func New(targets []Target) (*Proxy, error) {
	parsed := make(map[string]*url.URL, len(targets))
	for _, p := range targets {
		u, err := url.Parse(p.BaseURL)
		if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			return nil, fmt.Errorf("invalid base URL for endpoint %q", p.ID)
		}
		if p.ID == "" || p.Timeout <= 0 {
			return nil, fmt.Errorf("invalid ID or timeout for endpoint %q", p.ID)
		}
		if _, ok := parsed[p.ID]; ok {
			return nil, fmt.Errorf("duplicate endpoint %q", p.ID)
		}
		parsed[p.ID] = u
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConns = 256
	transport.MaxIdleConnsPerHost = 64
	transport.ResponseHeaderTimeout = 30 * time.Second
	result := &Proxy{transport: transport, upstreams: make(map[string]upstream, len(targets))}
	for _, p := range targets {
		target := parsed[p.ID]
		headers := maps.Clone(p.Headers)
		proxy := &httputil.ReverseProxy{
			Transport:     transport,
			FlushInterval: -1,
			Rewrite: func(r *httputil.ProxyRequest) {
				r.SetURL(target)
				r.Out.URL.Path = strings.TrimRight(target.Path, "/") + "/chat/completions"
				r.Out.URL.RawPath = ""
				r.Out.URL.RawQuery = ""
				// Only explicitly approved headers cross the trust boundary.
				r.Out.Header = make(http.Header)
				for k, v := range headers {
					r.Out.Header.Set(k, v)
				}
				r.Out.Header.Set("Content-Type", "application/json")
				r.Out.Header.Set("Authorization", "Bearer "+p.APIKey)
				r.Out.Header.Set("X-Request-ID", r.In.Header.Get("X-Request-ID"))
			},
			ModifyResponse: func(r *http.Response) error {
				// Do not expose provider cookies, internal headers, or echoed credentials.
				h := make(http.Header)
				for _, key := range []string{"Content-Type", "Retry-After"} {
					if v := r.Header.Get(key); v != "" {
						h.Set(key, v)
					}
				}
				h.Set("Cache-Control", "no-store")
				h.Set("X-Accel-Buffering", "no")
				r.Header = h
				return nil
			},
			ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
				status, code, message := 502, "upstream_error", "upstream request failed"
				if errors.Is(err, context.DeadlineExceeded) {
					status, code, message = 504, "request_timeout", "upstream request timeout"
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(status)
				_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"message": message, "type": "api_error", "param": nil, "code": code}})
			},
		}
		result.upstreams[p.ID] = upstream{proxy: proxy, timeout: p.Timeout}
	}
	return result, nil
}

// Forward retains downstream cancellation and applies the selected endpoint's deadline.
func (p *Proxy) Forward(w http.ResponseWriter, r *http.Request, id string) {
	u, ok := p.upstreams[id]
	if !ok {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"message": "selected endpoint is unavailable", "type": "server_error", "param": nil, "code": "service_unavailable"}})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), u.timeout)
	defer cancel()
	u.proxy.ServeHTTP(w, r.Clone(ctx))
}

// CloseIdleConnections releases pooled connections after HTTP request draining.
func (p *Proxy) CloseIdleConnections() { p.transport.CloseIdleConnections() }
