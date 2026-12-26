// Package config 定义网关的配置结构、默认值与校验规则。
// 配置来源优先级：命令行参数 > 环境变量 > 配置文件 > 代码默认值。
package config

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// 支持的运行环境。
const (
	EnvDev     = "dev"
	EnvStaging = "staging"
	EnvProd    = "prod"
)

const (
	SchedulerRoundRobin     = "round_robin"
	SchedulerP2C            = "p2c"
	SchedulerConsistentHash = "consistent_hash"
)

// Config 是网关的完整配置，mapstructure tag 与 yaml 键一一对应。
type Config struct {
	App     App     `mapstructure:"app"`     // 应用基础信息（名称、环境、调试开关）
	Server  Server  `mapstructure:"server"`  // HTTP 服务端监听、超时与跨域配置
	Log     Log     `mapstructure:"log"`     // 日志级别、格式与输出目标配置
	Gateway Gateway `mapstructure:"gateway"` // AI 网关业务配置（鉴权、并发、调度、上游）
}

// App 描述应用自身的基础信息。
type App struct {
	// Name 应用名，用于日志、指标与默认配置路径。
	Name string `mapstructure:"name"`
	// Env 运行环境：dev | staging | prod。
	Env string `mapstructure:"env"`
	// Debug 调试模式，开启后使用 gin debug 模式并输出更详细的日志。
	Debug bool `mapstructure:"debug"`
}

// Server 描述 HTTP 服务的监听与超时设置。
type Server struct {
	// Host 监听地址，例如 0.0.0.0 或 127.0.0.1。
	Host string `mapstructure:"host"`
	// Port 监听端口（1–65535）。
	Port int `mapstructure:"port"`

	// ReadTimeout 读取整个请求（含 body）的超时时间。
	ReadTimeout time.Duration `mapstructure:"read_timeout"`
	// ReadHeaderTimeout 读取请求头的超时时间，用于防御慢速 header 攻击。
	ReadHeaderTimeout time.Duration `mapstructure:"read_header_timeout"`
	// WriteTimeout 写响应的超时时间。0 表示不限制，SSE 流式转发场景应保持 0。
	WriteTimeout time.Duration `mapstructure:"write_timeout"`
	// IdleTimeout keep-alive 连接的空闲超时时间。
	IdleTimeout time.Duration `mapstructure:"idle_timeout"`
	// ShutdownTimeout 优雅退出的最长等待时间。
	ShutdownTimeout time.Duration `mapstructure:"shutdown_timeout"`
	// MaxHeaderBytes 请求头最大字节数。
	MaxHeaderBytes int `mapstructure:"max_header_bytes"`
	// TrustedProxies 可信代理列表，为空表示不信任任何代理头（不解析 X-Forwarded-For）。
	TrustedProxies []string `mapstructure:"trusted_proxies"`
	// CORS 跨域访问控制配置。
	CORS CORS `mapstructure:"cors"`
}

// CORS 跨域配置。
type CORS struct {
	Enabled          bool     `mapstructure:"enabled"`           // 是否启用 CORS 中间件
	AllowOrigins     []string `mapstructure:"allow_origins"`     // 允许的跨域来源列表
	AllowMethods     []string `mapstructure:"allow_methods"`     // 允许的 HTTP 方法列表
	AllowHeaders     []string `mapstructure:"allow_headers"`     // 允许客户端携带的请求头列表
	ExposeHeaders    []string `mapstructure:"expose_headers"`    // 允许浏览器读取的响应头列表
	AllowCredentials bool     `mapstructure:"allow_credentials"` // 是否允许携带 Cookie 等凭据
	MaxAge           int      `mapstructure:"max_age"`           // 预检请求（OPTIONS）缓存秒数
}

// Log 日志配置。
type Log struct {
	// Level 日志级别：debug | info | warn | error。
	Level string `mapstructure:"level"`
	// Format 日志格式：json | console。
	Format string `mapstructure:"format"`
	// Output 输出目标：stdout | stderr | 文件路径。
	Output string `mapstructure:"output"`
	// Caller 是否记录调用位置。
	Caller bool `mapstructure:"caller"`
}

// Gateway 与 AI 网关业务相关的配置，后续 provider、路由策略在此扩展。
type Gateway struct {
	// APIKeys 允许调用网关的 Bearer 访问密钥列表（启用上游时必填）。
	APIKeys []string `mapstructure:"api_keys"`
	// MaxConcurrent 网关进程级最大在途请求数，保护网关自身内存与协程。
	MaxConcurrent int `mapstructure:"max_concurrent"`
	// MaxBodyBytes 单次请求体最大字节数（默认 1 MiB）。
	MaxBodyBytes int64 `mapstructure:"max_body_bytes"`
	// DefaultProvider 默认 provider 名称，未按模型命中时使用。
	DefaultProvider string `mapstructure:"default_provider"`
	// RequestTimeout 转发到上游 provider 的整体超时时间（包含流式响应）。
	RequestTimeout time.Duration `mapstructure:"request_timeout"`
	// Providers 上游 provider 列表。
	Providers []Provider `mapstructure:"providers"`
	// Scheduler 实例调度策略：round_robin | p2c | consistent_hash。
	Scheduler string `mapstructure:"scheduler"`
	// StreamIdleTimeout 上游流式响应的读空闲超时（0 表示不限制）。
	StreamIdleTimeout time.Duration `mapstructure:"stream_idle_timeout"`
	// DownstreamWriteTimeout 下游客户端单块写入期限，防慢客户端永久占槽（0 表示不限制）。
	DownstreamWriteTimeout time.Duration `mapstructure:"downstream_write_timeout"`
}

// Provider 单个上游模型服务的配置。
type Provider struct {
	Name          string            `mapstructure:"name"`           // 上游实例唯一标识名称
	Type          string            `mapstructure:"type"`           // 上游协议类型（当前支持 openai）
	BaseURL       string            `mapstructure:"base_url"`       // 上游基础地址（含 API 前缀，如 http://127.0.0.1:9000/v1）
	APIKey        string            `mapstructure:"api_key"`        // 调用该上游时注入的 Bearer 密钥
	Enabled       bool              `mapstructure:"enabled"`        // 是否启用该上游实例
	Timeout       time.Duration     `mapstructure:"timeout"`        // 单实例整体超时（0 表示继承 gateway.request_timeout）
	MaxConcurrent int               `mapstructure:"max_concurrent"` // 单实例最大在途并发数（0 表示使用调度器默认值）
	Models        []string          `mapstructure:"models"`         // 该实例对外提供的逻辑模型名列表
	Headers       map[string]string `mapstructure:"headers"`        // 转发给该上游时附带的自定义请求头
}

// Default 返回配置的默认值，viper 只会覆盖配置文件中显式出现的键。
func Default() *Config {
	return &Config{
		App: App{
			Name:  "next-gateway",
			Env:   EnvDev,
			Debug: false,
		},
		Server: Server{
			Host:              "0.0.0.0",
			Port:              8080,
			ReadTimeout:       30 * time.Second,
			ReadHeaderTimeout: 10 * time.Second,
			// 默认不限制写超时，避免 SSE 流式响应被截断。
			WriteTimeout:    0,
			IdleTimeout:     120 * time.Second,
			ShutdownTimeout: 15 * time.Second,
			MaxHeaderBytes:  1 << 20,
			TrustedProxies:  []string{"127.0.0.1", "::1"},
			CORS: CORS{
				Enabled:          false,
				AllowOrigins:     []string{"*"},
				AllowMethods:     []string{"GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"},
				AllowHeaders:     []string{"*"},
				AllowCredentials: false,
				MaxAge:           86400,
			},
		},
		Log: Log{
			Level:  "info",
			Format: "json",
			Output: "stdout",
			Caller: true,
		},
		Gateway: Gateway{
			RequestTimeout:         120 * time.Second,
			MaxConcurrent:          128,
			MaxBodyBytes:           1 << 20,
			Scheduler:              SchedulerRoundRobin,
			StreamIdleTimeout:      30 * time.Second,
			DownstreamWriteTimeout: 10 * time.Second,
		},
	}
}

// Addr 返回 HTTP 监听地址。
func (c *Config) Addr() string {
	return net.JoinHostPort(c.Server.Host, strconv.Itoa(c.Server.Port))
}

// Validate 校验配置合法性，返回聚合后的所有错误。
func (c *Config) Validate() error {
	var errs []error

	if strings.TrimSpace(c.App.Name) == "" {
		errs = append(errs, errors.New("app.name 不能为空"))
	}
	switch c.App.Env {
	case EnvDev, EnvStaging, EnvProd:
	default:
		errs = append(errs, fmt.Errorf("app.env 取值非法: %q（可选 dev|staging|prod）", c.App.Env))
	}

	if c.Server.Port < 1 || c.Server.Port > 65535 {
		errs = append(errs, fmt.Errorf("server.port 取值非法: %d", c.Server.Port))
	}
	if c.Server.ReadTimeout < 0 || c.Server.ReadHeaderTimeout < 0 || c.Server.WriteTimeout < 0 || c.Server.IdleTimeout < 0 {
		errs = append(errs, errors.New("server 超时时间不能为负数"))
	}
	if c.Server.ShutdownTimeout <= 0 {
		errs = append(errs, errors.New("server.shutdown_timeout 必须大于 0"))
	}
	if c.Server.MaxHeaderBytes < 0 {
		errs = append(errs, errors.New("server.max_header_bytes 不能为负数"))
	}
	if c.Server.CORS.MaxAge < 0 {
		errs = append(errs, errors.New("server.cors.max_age 不能为负数"))
	}

	switch strings.ToLower(c.Log.Level) {
	case "debug", "info", "warn", "warning", "error", "dpanic", "panic", "fatal":
	default:
		errs = append(errs, fmt.Errorf("log.level 取值非法: %q", c.Log.Level))
	}
	switch strings.ToLower(c.Log.Format) {
	case "json", "console":
	default:
		errs = append(errs, fmt.Errorf("log.format 取值非法: %q（可选 json|console）", c.Log.Format))
	}

	if c.Gateway.MaxConcurrent <= 0 || c.Gateway.MaxBodyBytes <= 0 {
		errs = append(errs, errors.New("gateway.max_concurrent 和 max_body_bytes 必须大于 0"))
	}
	for _, key := range c.Gateway.APIKeys {
		if strings.TrimSpace(key) == "" {
			errs = append(errs, errors.New("gateway.api_keys 不能包含空密钥"))
		}
	}
	if c.Gateway.RequestTimeout <= 0 {
		errs = append(errs, errors.New("gateway.request_timeout 必须大于 0"))
	}

	if c.Gateway.StreamIdleTimeout < 0 {
		errs = append(errs, errors.New("gateway.stream_idle_timeout 必须大于等于 0"))
	}

	if c.Gateway.DownstreamWriteTimeout < 0 {
		errs = append(errs, errors.New("gateway.downstream_write_timeout 必须大于等于 0"))
	}

	switch c.Gateway.Scheduler {
	case SchedulerRoundRobin, SchedulerP2C, SchedulerConsistentHash:
	default:
		errs = append(errs, fmt.Errorf("gateway.scheduler 取值非法: %q（可选 round_robin|p2c|consistent_hash）", c.Gateway.Scheduler))
	}

	seen := make(map[string]struct{}, len(c.Gateway.Providers))
	enabled := make(map[string]bool, len(c.Gateway.Providers))
	for i, p := range c.Gateway.Providers {
		if strings.TrimSpace(p.Name) == "" {
			errs = append(errs, fmt.Errorf("gateway.providers[%d].name 不能为空", i))
			continue
		}
		if _, ok := seen[p.Name]; ok {
			errs = append(errs, fmt.Errorf("gateway.providers 中存在重复的 name: %q", p.Name))
		}
		seen[p.Name] = struct{}{}
		enabled[p.Name] = p.Enabled
		if p.Enabled {
			if len(c.Gateway.APIKeys) == 0 {
				errs = append(errs, errors.New("启用 provider 时必须配置 gateway.api_keys"))
			}
			u, err := url.Parse(p.BaseURL)
			if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
				errs = append(errs, fmt.Errorf("provider %s base_url 必须为无凭据、查询和片段的 HTTP(S) URL", p.Name))
			}
			if p.Type != "openai" {
				errs = append(errs, fmt.Errorf("provider %s 当前仅支持 type=openai", p.Name))
			}
			models := make(map[string]bool)
			for _, model := range p.Models {
				if strings.TrimSpace(model) == "" || models[model] {
					errs = append(errs, fmt.Errorf("model 为空或重复: %q", model))
				}
				models[model] = true
			}
		}
		if p.Timeout < 0 {
			errs = append(errs, fmt.Errorf("gateway.providers[%d].timeout 不能为负数", i))
		}

		if p.MaxConcurrent < 0 {
			errs = append(errs, fmt.Errorf("gateway.providers[%d].max_concurrent 不能为负数", i))
		}
	}
	if c.Gateway.DefaultProvider != "" {
		if !enabled[c.Gateway.DefaultProvider] {
			errs = append(errs, fmt.Errorf("gateway.default_provider %q 未在 providers 中启用", c.Gateway.DefaultProvider))
		}
	}

	return errors.Join(errs...)
}
