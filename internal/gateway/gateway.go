// Package gateway implements a bounded, OpenAI-compatible HTTP data plane.
package gateway

import (
	"bytes"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/nexthopecoming/next-gateway/internal/errcode"
	"github.com/nexthopecoming/next-gateway/internal/proxy"
	"github.com/nexthopecoming/next-gateway/internal/response"
	"github.com/nexthopecoming/next-gateway/internal/scheduler"
	"go.uber.org/zap"
)

// Selector is the routing dependency consumed by the HTTP gateway.
type Selector interface {
	Select(req scheduler.SelectRequest) (scheduler.Lease, error)
	Models() []string
}

// Forwarder sends a request to the endpoint selected by Selector.
type Forwarder interface {
	Forward(http.ResponseWriter, *http.Request, string) proxy.Result
}

type Options struct {
	APIKeys       []string
	MaxConcurrent int
	MaxBodyBytes  int64
	Logger        *zap.Logger
}

type Gateway struct {
	keys      [][32]byte
	selector  Selector
	forwarder Forwarder
	slots     chan struct{}
	maxBody   int64
	log       *zap.Logger
}

func New(opts Options, selector Selector, forwarder Forwarder) (*Gateway, error) {
	if opts.MaxConcurrent <= 0 || opts.MaxBodyBytes <= 0 || selector == nil || forwarder == nil {
		return nil, errors.New("invalid gateway limits or missing dependencies")
	}

	if opts.Logger == nil {
		opts.Logger = zap.NewNop()
	}
	g := &Gateway{
		keys:      make([][32]byte, 0, len(opts.APIKeys)),
		selector:  selector,
		forwarder: forwarder,
		slots:     make(chan struct{}, opts.MaxConcurrent),
		maxBody:   opts.MaxBodyBytes,
		log:       opts.Logger,
	}
	for _, key := range opts.APIKeys {
		if strings.TrimSpace(key) == "" {
			return nil, errors.New("empty gateway API key")
		}
		g.keys = append(g.keys, sha256.Sum256([]byte(key)))
	}
	return g, nil
}

func (g *Gateway) Authenticate(c *gin.Context) {
	value := c.GetHeader("Authorization")
	scheme, key, ok := strings.Cut(value, " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		response.Abort(c, errcode.ErrUnauthorized)
		return
	}
	digest := sha256.Sum256([]byte(key))
	match := 0
	for _, expected := range g.keys {
		match |= subtle.ConstantTimeCompare(digest[:], expected[:])
	}
	if match != 1 {
		response.Abort(c, errcode.ErrUnauthorized)
		return
	}
	c.Next()
}

func (g *Gateway) Models(c *gin.Context) {
	names := g.selector.Models()
	data := make([]gin.H, 0, len(names))
	for _, name := range names {
		data = append(data, gin.H{"id": name, "object": "model", "created": 0, "owned_by": "next-gateway"})
	}
	c.JSON(http.StatusOK, gin.H{"object": "list", "data": data})
}

func (g *Gateway) Chat(c *gin.Context) {
	start := time.Now()
	// Admit before reading the body to bound memory even for malformed requests.
	select {
	case g.slots <- struct{}{}:
		defer func() { <-g.slots }()
	default:
		c.Header("Retry-After", "1")
		response.Abort(c, errcode.ErrUnavailable.WithMessage("gateway concurrency limit reached"))
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(c.Writer, c.Request.Body, g.maxBody))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			response.Abort(c, errcode.New("request_too_large", http.StatusRequestEntityTooLarge, errcode.TypeInvalidRequest, "request body too large"))
		} else {
			response.Abort(c, errcode.ErrBadRequest)
		}
		return
	}
	var request struct {
		Model string `json:"model"`
	}
	if err := json.Unmarshal(body, &request); err != nil || strings.TrimSpace(request.Model) == "" {
		response.Abort(c, errcode.ErrBadRequest.WithMessage("valid JSON with a non-empty model is required"))
		return
	}

	sessionID := strings.TrimSpace(c.GetHeader("X-Session-ID"))
	lease, err := g.selector.Select(scheduler.SelectRequest{
		Model:     request.Model,
		SessionID: sessionID,
	})

	if err != nil {
		if errors.Is(err, scheduler.ErrNoAvailableEndpoint) {
			c.Header("Retry-After", "1")
			response.Abort(c, errcode.ErrUnavailable.WithMessage("no available upstream endpoint"))
			return
		}
		response.Abort(c, errcode.ErrNotFound.WithMessage("model is not configured"))
		return
	}
	defer lease.Release()

	r := c.Request.Clone(c.Request.Context())
	r.Body = io.NopCloser(bytes.NewReader(body))
	r.ContentLength = int64(len(body))
	r.Header.Set("X-Request-ID", c.Writer.Header().Get("X-Request-ID"))
	res := g.forwarder.Forward(c.Writer, r, lease.EndpointID)
	fields := []zap.Field{
		zap.String("request_id", c.Writer.Header().Get("X-Request-ID")),
		zap.String("model", request.Model),
		zap.String("endpoint", lease.EndpointID),
		zap.Int("status", res.StatusCode),
		zap.Bool("stream", res.Stream),
		zap.String("outcome", string(res.Outcome)),
		zap.Duration("ttfc", res.TTFC),
		zap.Int64("bytes_sent", res.BytesSent),
		zap.Duration("latency", time.Since(start)),
	}
	if res.Outcome == proxy.OutcomeOK || res.Outcome == proxy.OutcomeClientCanceled {
		g.log.Info("chat request completed", fields...)
	} else {
		g.log.Warn("chat request completed", fields...)
	}
}
