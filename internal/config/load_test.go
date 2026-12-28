package config_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/spf13/pflag"

	"github.com/nexthopecoming/next-gateway/internal/config"
)

func writeConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("写入测试配置失败: %v", err)
	}
	return path
}

func TestLoadFromFile(t *testing.T) {
	path := writeConfig(t, `
app:
  name: test-gateway
  env: staging
server:
  port: 9090
  read_timeout: 5s
log:
  level: debug
  format: console
gateway:
  default_provider: openai
  api_keys: [test-key]
  providers:
    - name: openai
      type: openai
      base_url: http://localhost:9000/v1
      enabled: true
      models: [gpt-4o]
`)

	cfg, err := config.Load(path, nil)
	if err != nil {
		t.Fatalf("加载配置失败: %v", err)
	}
	if cfg.App.Name != "test-gateway" || cfg.App.Env != config.EnvStaging {
		t.Fatalf("app 配置未正确加载: %+v", cfg.App)
	}
	if cfg.Server.Port != 9090 {
		t.Fatalf("server.port 期望 9090，实际 %d", cfg.Server.Port)
	}
	if cfg.Server.ReadTimeout != 5*time.Second {
		t.Fatalf("server.read_timeout 期望 5s，实际 %v", cfg.Server.ReadTimeout)
	}
	// 未在文件中配置的项应保持默认值。
	if cfg.Server.ShutdownTimeout != config.Default().Server.ShutdownTimeout {
		t.Fatalf("未配置项未使用默认值: %v", cfg.Server.ShutdownTimeout)
	}
	if cfg.Log.Level != "debug" || cfg.Log.Format != "console" {
		t.Fatalf("log 配置未正确加载: %+v", cfg.Log)
	}
	if cfg.Gateway.DefaultProvider != "openai" || len(cfg.Gateway.Providers) != 1 {
		t.Fatalf("gateway 配置未正确加载: %+v", cfg.Gateway)
	}
}

func TestLoadWithEnvExpansion(t *testing.T) {
	t.Setenv("TEST_OPENAI_API_KEY", "sk-test")
	path := writeConfig(t, `
gateway:
  providers:
    - name: openai
      api_key: ${TEST_OPENAI_API_KEY}
`)

	cfg, err := config.Load(path, nil)
	if err != nil {
		t.Fatalf("加载配置失败: %v", err)
	}
	if got := cfg.Gateway.Providers[0].APIKey; got != "sk-test" {
		t.Fatalf("环境变量未注入，实际 %q", got)
	}
}

func TestLoadFlagOverridesFile(t *testing.T) {
	path := writeConfig(t, `
server:
  port: 8080
log:
  level: info
`)

	fs := pflag.NewFlagSet("test", pflag.ContinueOnError)
	fs.Int("server.port", 0, "")
	fs.String("log.level", "", "")
	if err := fs.Set("server.port", "18080"); err != nil {
		t.Fatalf("设置 flag 失败: %v", err)
	}
	if err := fs.Set("log.level", "warn"); err != nil {
		t.Fatalf("设置 flag 失败: %v", err)
	}

	cfg, err := config.Load(path, fs)
	if err != nil {
		t.Fatalf("加载配置失败: %v", err)
	}
	if cfg.Server.Port != 18080 {
		t.Fatalf("命令行参数未覆盖配置文件，实际 port=%d", cfg.Server.Port)
	}
	if cfg.Log.Level != "warn" {
		t.Fatalf("命令行参数未覆盖配置文件，实际 level=%s", cfg.Log.Level)
	}
}

func TestLoadInvalidConfig(t *testing.T) {
	path := writeConfig(t, `
app:
  env: unknown
server:
  port: 70000
log:
  format: xml
`)

	_, err := config.Load(path, nil)
	if err == nil {
		t.Fatal("期望配置校验失败，实际通过")
	}
	for _, want := range []string{"app.env", "server.port", "log.format"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("校验错误应包含 %q，实际: %v", want, err)
		}
	}
}

func TestLoadMissingFile(t *testing.T) {
	if _, err := config.Load(filepath.Join(t.TempDir(), "missing.yaml"), nil); err == nil {
		t.Fatal("指定不存在的配置文件时应返回错误")
	}
}

func TestEnvironmentWithoutFileKeys(t *testing.T) {
	path := writeConfig(t, "app:\n  name: test\n")
	t.Setenv("NEXT_GATEWAY_GATEWAY_MAX_CONCURRENT", "7")
	t.Setenv("NEXT_GATEWAY_GATEWAY_REQUEST_TIMEOUT", "3s")
	t.Setenv("NEXT_GATEWAY_GATEWAY_API_KEYS", "alpha,beta")
	t.Setenv("NEXT_GATEWAY_SERVER_PORT", "9090")
	cfg, err := config.Load(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Gateway.MaxConcurrent != 7 || cfg.Gateway.RequestTimeout != 3*time.Second || cfg.Server.Port != 9090 || len(cfg.Gateway.APIKeys) != 2 {
		t.Fatalf("env overrides missing: %+v", cfg)
	}
}

func TestFlagOverridesEnvironment(t *testing.T) {
	path := writeConfig(t, "server:\n  port: 8080\n")
	t.Setenv("NEXT_GATEWAY_SERVER_PORT", "9090")
	fs := pflag.NewFlagSet("test", pflag.ContinueOnError)
	fs.Int("server.port", 0, "")
	if err := fs.Set("server.port", "18080"); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(path, fs)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Server.Port != 18080 {
		t.Fatalf("flag lost precedence: %d", cfg.Server.Port)
	}
}

func TestInvalidEnvironmentRejected(t *testing.T) {
	path := writeConfig(t, "app:\n  name: test\n")
	t.Setenv("NEXT_GATEWAY_GATEWAY_MAX_CONCURRENT", "0")
	if _, err := config.Load(path, nil); err == nil {
		t.Fatal("invalid env accepted")
	}
}

func TestDisabledDefaultProviderRejected(t *testing.T) {
	path := writeConfig(t, "gateway:\n  default_provider: disabled\n  providers:\n    - name: disabled\n      enabled: false\n")
	if _, err := config.Load(path, nil); err == nil {
		t.Fatal("disabled default provider accepted")
	}
}

func TestEtcdDiscoveryConfig(t *testing.T) {
	// 1. 合法的 etcd 动态发现配置：自动补全默认 prefix/dial_timeout，并允许指定动态 default_provider
	validPath := writeConfig(t, `
gateway:
  api_keys: [client-secret]
  default_provider: ep-1
  discovery:
    etcd:
      enabled: true
      endpoints: [127.0.0.1:2379]
      upstream_api_keys:
        ep-1: sk-local-1
`)
	cfg, err := config.Load(validPath, nil)
	if err != nil {
		t.Fatalf("合法 etcd 配置校验失败: %v", err)
	}
	if cfg.Gateway.Discovery.Etcd.Prefix != "/next-gateway/v1/endpoints/" {
		t.Fatalf("默认 prefix 不符: %q", cfg.Gateway.Discovery.Etcd.Prefix)
	}
	if cfg.Gateway.Discovery.Etcd.DialTimeout != 5*time.Second {
		t.Fatalf("默认 dial_timeout 不符: %v", cfg.Gateway.Discovery.Etcd.DialTimeout)
	}
	if cfg.Gateway.Discovery.Etcd.UpstreamAPIKeys["ep-1"] != "sk-local-1" {
		t.Fatalf("upstream_api_keys 未加载: %+v", cfg.Gateway.Discovery.Etcd.UpstreamAPIKeys)
	}

	// 2. 开启 etcd 但缺少 endpoints 与 api_keys 时必须拒绝
	invalidPath := writeConfig(t, `
gateway:
  discovery:
    etcd:
      enabled: true
      dial_timeout: 0s
`)
	_, err = config.Load(invalidPath, nil)
	if err == nil {
		t.Fatal("非法 etcd 配置不应通过校验")
	}
	for _, want := range []string{"endpoints", "dial_timeout", "api_keys"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("校验错误应包含 %q，实际: %v", want, err)
		}
	}
}
