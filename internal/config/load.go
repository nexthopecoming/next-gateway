package config

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/spf13/pflag"
	"github.com/spf13/viper"
)

// EnvPrefix 环境变量前缀，例如 app.name 对应 NEXT_GATEWAY_APP_NAME。
const EnvPrefix = "NEXT_GATEWAY"

// EnvConfigFile 指定配置文件路径的环境变量。
const EnvConfigFile = EnvPrefix + "_CONFIG"

// defaultConfigName 默认配置文件名。
const defaultConfigName = "config.yaml"

// Load 按「命令行参数 > 环境变量 > 配置文件 > 默认值」的优先级加载配置。
// path 为空时依次在 ./、./configs、$HOME/.next-gateway、/etc/next-gateway 下查找 config.yaml；
// 配置文件中的 ${ENV_VAR} 会被环境变量替换，便于注入密钥。
func Load(path string, flags *pflag.FlagSet) (*Config, error) {
	file, err := resolveFile(path)
	if err != nil {
		return nil, err
	}

	v := viper.New()
	v.SetConfigType("yaml")
	v.SetEnvPrefix(EnvPrefix)
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_", "-", "_"))
	v.AutomaticEnv()
	// Explicit bindings make env-only keys visible to Unmarshal, even without YAML.
	for _, key := range environmentKeys {
		if err := v.BindEnv(key); err != nil {
			return nil, fmt.Errorf("绑定环境变量 %s: %w", key, err)
		}
	}

	if file != "" {
		content, err := os.ReadFile(file)
		if err != nil {
			return nil, fmt.Errorf("读取配置文件 %s 失败: %w", file, err)
		}
		if err := v.ReadConfig(bytes.NewReader([]byte(os.ExpandEnv(string(content))))); err != nil {
			return nil, fmt.Errorf("解析配置文件 %s 失败: %w", file, err)
		}
	}

	if flags != nil {
		if err := v.BindPFlags(flags); err != nil {
			return nil, fmt.Errorf("绑定命令行参数失败: %w", err)
		}
	}

	// 先填充默认值，viper 仅覆盖配置文件中出现的键，未配置项保持默认。
	cfg := Default()
	if err := v.Unmarshal(cfg); err != nil {
		return nil, fmt.Errorf("解析配置失败: %w", err)
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("配置校验失败: %w", err)
	}
	return cfg, nil
}

// resolveFile 解析配置文件绝对路径；未指定且未找到时返回空字符串（仅使用默认值与环境变量）。
func resolveFile(path string) (string, error) {
	if path == "" {
		path = os.Getenv(EnvConfigFile)
	}
	if path != "" {
		abs, err := filepath.Abs(path)
		if err != nil {
			return "", fmt.Errorf("解析配置文件路径失败: %w", err)
		}
		if _, err := os.Stat(abs); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return "", fmt.Errorf("配置文件 %s 不存在", abs)
			}
			return "", fmt.Errorf("访问配置文件 %s 失败: %w", abs, err)
		}
		return abs, nil
	}

	home, _ := os.UserHomeDir()
	for _, dir := range []string{".", "./configs", filepath.Join(home, ".next-gateway"), "/etc/next-gateway"} {
		if dir == "" {
			continue
		}
		candidate := filepath.Join(dir, defaultConfigName)
		if info, err := os.Stat(candidate); err == nil && !info.IsDir() {
			abs, err := filepath.Abs(candidate)
			if err != nil {
				continue
			}
			return abs, nil
		}
	}
	return "", nil
}

// Structured provider entries remain YAML-only (with optional env placeholders).
var environmentKeys = []string{
	"app.name", "app.env", "app.debug",
	"server.host", "server.port", "server.read_timeout", "server.read_header_timeout",
	"server.write_timeout", "server.idle_timeout", "server.shutdown_timeout", "server.max_header_bytes", "server.trusted_proxies",
	"server.cors.enabled", "server.cors.allow_origins", "server.cors.allow_methods", "server.cors.allow_headers",
	"server.cors.expose_headers", "server.cors.allow_credentials", "server.cors.max_age",
	"log.level", "log.format", "log.output", "log.caller",
	"gateway.api_keys", "gateway.max_concurrent", "gateway.max_body_bytes", "gateway.default_provider", "gateway.request_timeout",
	"gateway.scheduler", "gateway.stream_idle_timeout", "gateway.downstream_write_timeout",
}
