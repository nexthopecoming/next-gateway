# Next Gateway

初次阅读可从[设计速读](docs/DESIGN_OVERVIEW.md)开始，跑完本机演示后用[项目面试 23 问](docs/INTERVIEW.md)自测。

面向企业内部大模型调用的 Go 网关。当前已具备工程基础与首版数据面：网关鉴权、静态模型路由、普通/SSE 转发、并发准入、请求体限制和取消传播。多租户、分布式配额、故障路由与性能报告仍在规划中，见 [架构方案与重构验收](docs/ARCHITECTURE.md)及[工程与求职路线](docs/ROADMAP.md)。

## 本机练习：取消一条 SSE 请求

在仓库根目录运行 `make demo`。它通过 [TestLocalDemo](internal/gateway/demo_test.go) 在临时回环端口启动网关路由和两个模拟上游，结束后自动关闭。无需 GPU、厂商密钥或 etcd。测试直接装配路由，不覆盖 CLI 和配置文件加载。

先看四次请求按 A、B、A、B 轮询。第五次请求由 A 发出 SSE 首行后暂停。此时唯一并发槽仍被占用，新请求返回 503。客户端取消后 A 收到取消信号，下一次成功请求到达 B。模拟延迟由测试指定，首行耗时不能代表真实模型 TTFT。

沿 [Chat](internal/gateway/gateway.go) 里的准入、Select 和 Forward 追踪请求。尝试解释为什么 503 没有推进轮询计数，以及为什么收到上游取消信号后还需要等待网关释放槽位。

## AI 请求快速开始

```bash
export GATEWAY_API_KEY='replace-with-a-random-local-key'
export UPSTREAM_BASE_URL='http://127.0.0.1:9000/v1'
export UPSTREAM_API_KEY='your-provider-key'
go run ./cmd/gateway --config configs/config.gateway.yaml
```

先启动你自己的兼容上游，并把示例配置的 `demo-model` 换成上游支持的模型；以上命令不创建上游服务。随后调用：

```bash
curl -N http://127.0.0.1:8080/v1/chat/completions \
  -H "Authorization: Bearer $GATEWAY_API_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"model":"demo-model","messages":[{"role":"user","content":"你好"}],"stream":true}'
```

`GET /v1/models` 同样需要网关 Bearer 密钥。多个启用的 provider 可以声明同一模型，按模型分别轮询；同一 provider 内模型名不能重复。未匹配模型仅在设置 `default_provider` 时走默认上游。上游地址包含 API 前缀。`type` 当前只支持 `openai` 兼容透传，不转换其他协议。启用上游必须同时配置非空网关密钥。

默认单实例最多 128 个在途请求，请求体最大 1 MiB，整体上游期限 120 秒（包含流式响应），响应头等待上限 30 秒。超并发返回 503，超大请求返回 413。上游 HTTP 错误状态与响应体透传；连接失败返回 502，整体期限耗尽返回 504。流式响应提交后出错会截断连接，不能改写状态码。不会自动重试推理。

```bash
go test -race ./...
```

## 当前模块边界

`app` 统一创建日志、选择器、共享代理和 HTTP 服务；`server` 只接收并绑定处理器。`gateway` 负责 HTTP 请求编排，`scheduler` 负责静态模型实例选择，`proxy` 负责上游连接与 SSE 转发。后两者不依赖 Gin。

当前仍使用静态配置；etcd 服务发现、metrics 采集和租户策略是后续工作。多实例轮询只是对照基线，不是负载感知调度。

## 技术栈

| 能力 | 选型 |
| --- | --- |
| 命令入口 | [cobra](https://github.com/spf13/cobra) + [pflag](https://github.com/spf13/pflag) |
| 配置 | [viper](https://github.com/spf13/viper) + YAML |
| 日志 | [zap](https://github.com/uber-go/zap) |
| HTTP | [gin](https://github.com/gin-gonic/gin) |

## 目录结构

```
.
├── cmd/gateway/main.go          # 进程入口，仅负责调用 cmd.Execute
├── internal/
│   ├── scheduler/               # 静态实例集合与每模型轮询
│   ├── proxy/                   # 上游 HTTP 连接池与转发
│   ├── gateway/                 # 鉴权、准入、请求编排
│   ├── app/                     # 依赖装配与进程生命周期（启动 → 等待信号 → 优雅退出）
│   ├── cmd/                     # cobra 命令树：root / version
│   ├── config/                  # 配置结构、默认值、校验、加载（viper + pflag + env）
│   ├── logger/                  # zap 初始化与全局 logger
│   ├── server/                  # HTTP 服务生命周期与路由装配
│   │   ├── middleware/          # RequestID / AccessLog / Recovery / CORS
│   │   └── router.go            # 中间件与路由注册
│   ├── handler/                 # HTTP 处理函数（健康检查、版本）
│   ├── response/                # 统一响应输出
│   ├── errcode/                 # 业务错误码（OpenAI 兼容错误结构）
│   └── version/                 # 构建期注入的版本信息
├── configs/                     # 多环境配置示例
├── Makefile
└── Dockerfile
```

依赖装配：`cmd → app → {config, logger, scheduler, proxy, gateway, server}`。gateway 通过小接口使用选择器和代理，server 不负责创建业务依赖。

## 快速开始

```bash
# 直接运行（自动查找 ./configs/config.yaml）
make run

# 指定配置与命令行参数
go run ./cmd/gateway --config configs/config.dev.yaml --server.port 8080 --log.level debug

# 编译 / 测试 / 交叉编译 / 镜像
make build
make test
make cross
make docker-build
```

## 配置

- 加载优先级：**命令行参数 > 环境变量 > 配置文件 > 代码默认值**
- 配置文件查找顺序（未显式指定 `--config` 时）：`./config.yaml`、`./configs/config.yaml`、`$HOME/.next-gateway/config.yaml`、`/etc/next-gateway/config.yaml`
- 也可用环境变量 `NEXT_GATEWAY_CONFIG` 指定配置文件路径
- 环境变量映射规则：配置键加前缀并转大写，`.` 替换为 `_`，例如 `log.level` → `NEXT_GATEWAY_LOG_LEVEL`
- 标量与字符串列表支持环境变量覆盖，即使 YAML 没有声明该字段；字符串列表用逗号分隔。`providers` 等结构化配置使用 YAML，不支持按数组下标映射环境变量。
- 配置文件支持 `${ENV_VAR}` 占位符，启动时用环境变量替换，便于注入密钥
- 未配置的项保持代码默认值；启动前会做完整校验，非法配置直接失败退出

常用命令行参数（名称与配置键一致）：

```
-c, --config string     配置文件路径
    --app.env string     运行环境：dev|staging|prod
    --app.debug          调试模式
    --log.level string   日志级别：debug|info|warn|error
    --log.format string  日志格式：json|console
    --server.port int    HTTP 监听端口
```

> `server.write_timeout` 默认 `0`（不限制），SSE 流式转发依赖此设置，生产环境不要随意调小。

## 接口

| 路径 | 说明 |
| --- | --- |
| `GET /healthz` | 存活探针，进程存活即返回 200 |
| `GET /readyz` | 就绪探针，开始监听返回 200，关闭过程中返回 503 |
| `GET /version` | 版本、commit、构建时间、Go 版本、平台 |

`POST /v1/chat/completions` 与 `GET /v1/models` 为已实现的 AI 接口，见 [router.go](internal/server/router.go)。

未命中路由与方法不允许时，均返回 OpenAI 兼容的错误结构：

```json
{
  "error": {
    "message": "route GET /v1/unknown not found",
    "type": "not_found_error",
    "param": null,
    "code": "not_found"
  }
}
```

## 可观测性

- 每个请求生成/透传 `X-Request-ID`，写入响应头与访问日志，便于链路追踪
- 访问日志字段：`request_id`、`method`、`path`、`status`、`size`、`latency`、`client_ip`、`query`、`user_agent`
- 状态码分级：`5xx` → error，`4xx` → warn，其余 → info
- panic 由 Recovery 中间件兜底，记录堆栈并返回 500，不会导致进程退出

## 优雅退出

`signal.NotifyContext` 监听 `SIGINT` / `SIGTERM`：

1. 停止接收新连接，`/readyz` 立即返回 503，便于负载均衡摘流
2. 等待存量请求完成，最长等待 `server.shutdown_timeout`
3. 超时后强制关闭，随后刷新并关闭日志等资源

## 后续扩展位置

| 需求 | 位置 |
| --- | --- |
| 新增 HTTP 路由（`/v1/chat/completions` 等） | `internal/server/router.go` |
| Provider 客户端、协议转换、SSE 转发 | 扩展 `internal/proxy`，在 `app.New` 中装配 |
| 新增中间件（鉴权、限流、指标） | `internal/server/middleware/`，在 `router.go` 注册 |
| 新增配置项 | `internal/config/config.go` 补字段 + 默认值 + 校验 |
| 后台任务 / 数据库连接 | `app.App` 中新增字段，退出时在 `Run` 的关闭阶段释放 |

## 构建信息注入

版本信息通过 ldflags 注入，`make build` / `make docker-build` 已自动处理：

```bash
-X github.com/nexthopecoming/next-gateway/internal/version.Version=v1.0.0
-X github.com/nexthopecoming/next-gateway/internal/version.Commit=abc1234
-X github.com/nexthopecoming/next-gateway/internal/version.Date=2026-01-01T00:00:00Z
```
