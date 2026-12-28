# Next Gateway

面向大模型推理服务的 Go AI 网关。提供 OpenAI 兼容数据面、两级并发准入保护、多策略负载调度（Round-Robin / P2C / 一致性哈希）、无锁不可变快照热切换、etcd 动态服务发现以及自研 SSE 流式转发与观测能力。

## 核心特性

- **OpenAI 兼容数据面与安全边界**：支持 `POST /v1/chat/completions` 与 `GET /v1/models`；网关侧采用 SHA-256 常量时间 Bearer 鉴权与有界请求体读取（`http.MaxBytesReader`）；上下游请求/响应头均采用白名单清洗，不透传客户端 `Cookie`、`X-Session-ID` 或上游内部头。
- **两级并发准入与幂等租约（Lease）**：
  - 网关全局并发槽（`gateway.max_concurrent`）在读取请求体前完成准入，保护网关自身内存与协程；
  - 单实例并发上限（`max_concurrent`）通过实例级短锁与 `sync.OnceFunc` 幂等释放函数构成 `Lease` 闭环，多模型共享同一上游实例配额，确保正常完成、超时、客户端取消或 panic 均无槽位泄漏。
- **多策略实例调度**：
  - `round_robin`：按模型原子计数轮询，单实例满载时在池内有界顺延；
  - `p2c`（Power of Two Choices）：随机双选比较单实例利用率（`inflight / limit`），适配异构容量与慢节点混合场景，满载后随机起点有界重选；
  - `consistent_hash`：基于 SHA-256 前 8 字节与虚拟节点（每实例 64 个）的确定性哈希环，按 `X-Session-ID` 实现会话亲和，无会话头自动回退 P2C，热点满载顺时针溢流至下一物理实例。
- **无锁不可变快照与实例代次隔离（`scheduler.Registry`）**：
  - 读路径通过 `atomic.Pointer` 零锁读取当前不可变路由快照，写路径采用三阶段 Copy-on-Write（全量校验零副作用 → 后台构新快照 → 先 `Drain` 再原子 `Store`）；
  - 同 ID 同 `Generation` 更新复用运行态保留在途 `inflight`；同 ID 换代自动隔离新旧代计数，旧 SSE 长流结束释放绝不误扣新代槽位；非法变更整体回滚并保留旧快照。
- **etcd 动态服务发现（`internal/discovery`）**：
  - 实现 `List(rev=R) → Watch(R+1)` 零空窗同步状态机，支持带抖动指数退避重连、遇 `ErrCompacted` 自动全量重建清僵尸节点、副本校验防毒丸污染；
  - 严格隔离密钥边界：etcd 仅存路由元数据，上游 `APIKey` 保留在本地 `upstream_api_keys`；未启用 etcd 时 100% 兼容静态 YAML 配置。
- **无状态 SSE 流式转发引擎与三段式超时**：
  - `proxy.Proxy` 仅维护全局共享 `http.Transport` 与固定 32KiB `sync.Pool` 缓冲区指针复用，按当次 `Lease` 携带的只读目标直接转发；
  - 响应头超时（30s）+ 整体请求期限（默认 120s）+ 上游流式读空闲超时（默认 30s，复用单个 `time.AfterFunc` 定时器）+ 逐块刷新的下游写期限（默认 10s，退出时清零以保护 Keep-Alive 复用），防止上游假死及慢客户端占槽。
- **SSE 旁路解析与脱敏摘要日志**：无阻塞旁路检查器支持任意 TCP 分片、UTF-8 跨片、多行 `data:` 与单行/单事件上限护栏（64KiB / 128KiB）；过滤心跳与空 `role` 计算真实首有效内容耗时（TTFC），精准分类 7 种终止态，输出不含消息正文、凭据与原始查询串的结构化 Zap 日志。
- **云原生工程基础**：支持 Flag > 环境变量 > YAML > 默认值配置体系、`${ENV_VAR}` 密钥注入、存活/就绪探针（`/healthz`、`/readyz`）、构建期版本注入与按序优雅退出（停 Watch → HTTP 排空 → 等 Watch 退出 → 关闭 etcd 与连接池）。

## 架构与请求链路

```mermaid
flowchart LR
    C[Client] --> MW["Middleware\nRequestID / AccessLog / Recovery"]
    MW --> Auth["Bearer Auth &\nGlobal Concurrency Slots"]
    Auth --> Parse["Bounded Body Read &\nModel / X-Session-ID"]
    Parse --> Reg["Registry (atomic.Pointer)\nRoundRobin / P2C / ConsistentHash"]
    Reg -->|Lease + Target + defer Release| Proxy["Stateless Streaming Proxy\nsync.Pool + Idle/Write Timeout"]
    Proxy --> Up[Upstream LLM Endpoints]
    Proxy -. side-channel .-> SSE["SSE Inspector\nTTFC & Outcome Summary Log"]
    Etcd["etcd (Optional)"] -->|List R -> Watch R+1| Watch["Discovery Watcher"]
    Watch -->|atomic CoW Update| Reg
```

模块边界：`cmd → app → {config, logger, discovery, scheduler, proxy, gateway, server}`。`app` 统一管理依赖装配与进程生命周期；`scheduler` 零 `net/http` 依赖，`proxy` 无状态仅依赖标准库 `net/http`。

## 目录结构

```text
.
├── cmd/gateway/main.go          # 进程入口
├── internal/
│   ├── app/                     # 依赖装配、回调注入与进程生命周期（启动 / 信号监听 / 优雅退出）
│   ├── cmd/                     # cobra 命令树（root / version）
│   ├── config/                  # 配置结构、默认值、校验与多源加载（viper + pflag + env）
│   ├── discovery/               # KVStore 抽象、List/Watch/Compact 状态机与 etcd clientv3 适配器
│   ├── scheduler/               # endpointRuntime、Lease、Registry 无锁快照、RoundRobin / P2C / ConsistentHash
│   ├── proxy/                   # 无状态共享连接池转发、ValidateTarget、三段超时、SSE 旁路解析与结果分类
│   ├── gateway/                 # Bearer 鉴权、全局并发准入、请求编排与脱敏摘要日志
│   ├── server/                  # HTTP 服务生命周期、路由装配与中间件
│   ├── handler/                 # /healthz、/readyz、/version 处理器
│   ├── logger/                  # zap 结构化日志初始化
│   ├── response/                # 统一响应输出
│   ├── errcode/                 # OpenAI 兼容错误码定义
│   └── version/                 # 构建期 ldflags 版本信息
├── api/
│   └── openapi.yaml             # OpenAPI 3.0.3 / Swagger 接口规范
├── configs/                     # 多环境与 etcd 动态发现配置示例
├── build/
│   ├── docker/                  # Dockerfile 与本地单节点 etcd Compose
│   └── k8s/                     # Kubernetes 部署清单目录
└── Makefile
```

## 快速开始

### 1. 静态配置运行

准备一个 OpenAI 兼容的上游推理服务（如 vLLM、Ollama 或托管 API），将 `configs/config.gateway.yaml` 中的 `demo-model` 替换为上游支持的模型后启动：

```bash
export GATEWAY_API_KEY='replace-with-a-random-local-key'
export UPSTREAM_BASE_URL='http://127.0.0.1:9000/v1'
export UPSTREAM_API_KEY='your-provider-key'

go run ./cmd/gateway --config configs/config.gateway.yaml
```

发起流式请求（使用 `consistent_hash` 策略时可附带 `X-Session-ID` 启用会话亲和）：

```bash
curl -N http://127.0.0.1:8080/v1/chat/completions \
  -H "Authorization: Bearer $GATEWAY_API_KEY" \
  -H 'Content-Type: application/json' \
  -H 'X-Session-ID: session-001' \
  -d '{"model":"demo-model","messages":[{"role":"user","content":"你好"}],"stream":true}'
```

### 2. etcd 动态发现运行（不停机扩缩容与换代）

```bash
# 1. 启动本地单节点 etcd
make etcd-up

# 2. 以动态发现模式启动网关
GATEWAY_API_KEY='demo-secret' go run ./cmd/gateway --config configs/config.etcd.yaml

# 3. 实时注册 / 换代 / 摘除上游实例（无需重启网关）
docker exec next-gateway-etcd etcdctl put /next-gateway/v1/endpoints/ep-1 \
  '{"id":"ep-1","generation":1,"base_url":"http://127.0.0.1:9001/v1","models":["demo-model"],"max_concurrent":16,"status":"ready"}'

docker exec next-gateway-etcd etcdctl del /next-gateway/v1/endpoints/ep-1
```

### 3. 构建与测试

```bash
make build         # 编译二进制到 bin/next-gateway
make test          # 运行全量竞态测试（go test -race -count=1 ./...）
make vet           # 静态检查（go vet ./...）
make demo          # 运行本机双上游 SSE、过载与取消恢复端到端演示
make etcd-up       # 启动本地单节点 etcd
make etcd-down     # 停止本地单节点 etcd
make cross         # 交叉编译 linux/amd64 与 linux/arm64
make docker-build  # 构建 Docker 镜像
```

## 配置说明

- **加载优先级**：命令行参数 > 环境变量 > YAML 配置文件 > 代码默认值
- **默认配置查找路径**（未传 `--config` 时）：`./config.yaml`、`./configs/config.yaml`、`$HOME/.next-gateway/config.yaml`、`/etc/next-gateway/config.yaml`，也可通过 `NEXT_GATEWAY_CONFIG` 指定
- **环境变量映射**：键名加前缀 `NEXT_GATEWAY_`，转大写并将 `.` 替换为 `_`（例如 `gateway.scheduler` → `NEXT_GATEWAY_GATEWAY_SCHEDULER`）；配置文件支持 `${ENV_VAR}` 占位符注入密钥

核心网关配置项：

| 配置键 | 默认值 | 说明 |
| --- | --- | --- |
| `gateway.api_keys` | `[]` | 网关访问密钥列表（启用上游或 etcd 时必填） |
| `gateway.scheduler` | `round_robin` | 调度策略：`round_robin` \| `p2c` \| `consistent_hash` |
| `gateway.max_concurrent` | `128` | 网关全局最大在途请求数 |
| `gateway.max_body_bytes` | `1048576` | 单次请求体大小上限（1 MiB） |
| `gateway.request_timeout` | `120s` | 上游整体请求期限（包含流式响应） |
| `gateway.stream_idle_timeout` | `30s` | 上游流式读空闲超时（0 表示不限制） |
| `gateway.downstream_write_timeout` | `10s` | 下游单块写入期限，防慢客户端占槽（0 表示不限制） |
| `gateway.default_provider` | `""` | 未命中模型时的可选默认上游名称 |
| `gateway.providers[].max_concurrent` | `64` | 单个上游实例的在途并发上限（0 表示使用默认值） |
| `gateway.discovery.etcd.enabled` | `false` | 是否启用 etcd 动态服务发现 |
| `gateway.discovery.etcd.endpoints` | `[]` | etcd 节点地址列表 |
| `gateway.discovery.etcd.prefix` | `/next-gateway/v1/endpoints/` | 监听的键前缀 |
| `gateway.discovery.etcd.dial_timeout` | `5s` | 建立 etcd 连接与首轮同步超时 |
| `gateway.discovery.etcd.upstream_api_keys` | `{}` | 按实例 ID 存本地上游密钥（不写入 etcd） |
| `server.write_timeout` | `0` | HTTP Server 全局写超时，SSE 场景须保持 `0` |

常用命令行参数：

```text
-c, --config string     配置文件路径
    --app.env string     运行环境：dev | staging | prod
    --app.debug          调试模式
    --log.level string   日志级别：debug | info | warn | error
    --log.format string  日志格式：json | console
    --server.port int    HTTP 监听端口
```

## HTTP 接口

| 方法与路径 | 鉴权 | 说明 |
| --- | --- | --- |
| `GET /healthz` | 无 | 存活探针，进程存活返回 `200` |
| `GET /readyz` | 无 | 就绪探针，正常服务返回 `200`，优雅退出阶段返回 `503` |
| `GET /version` | 无 | 返回版本、Commit、构建时间、Go 版本与平台 |
| `GET /v1/models` | Bearer | 返回当前活跃快照中的模型列表 |
| `POST /v1/chat/completions` | Bearer | OpenAI 兼容普通/SSE 聊天转发，支持可选 `X-Session-ID` 头 |

错误响应统一采用 OpenAI 兼容 JSON 结构：

```json
{
  "error": {
    "message": "no available upstream endpoint",
    "type": "server_error",
    "param": null,
    "code": "service_unavailable"
  }
}
```

关键状态码语义：`401`（鉴权失败）、`404`（未配置模型且无默认上游）、`413`（请求体超限）、`502`（上游连接失败）、`503`（网关或模型池满载，附带 `Retry-After: 1`）、`504`（上游超时）；上游业务状态码（如 `429`）与响应体原样透传，流式响应提交后中断不改写状态码、不自动重放。

## 测试覆盖

仓库内置单元测试与真实回环 TCP 集成测试，均通过 `go test -race -count=1 ./...` 验证：

- **调度、快照与并发租约**：实例级并发上限压测、幂等释放、不可逆 `Drain` / `Ready` 切换、P2C 满载改选、一致性哈希乱序建环一致性 / 扩容迁移率 / 热点溢流 / 空会话回退；`Registry` 高并发读写热切换、同代保留在途数、同 ID 换代隔离、非法更新零副作用回滚（`internal/scheduler/registry_test.go`），以及三实例 RR vs P2C 端到端对照测试（`internal/gateway/compare_test.go`）。
- **动态服务发现与不停机热换代**：`Watcher` 首轮全量对齐 + 本地 APIKey 注入、严格 `rev+1` 增量增改删、脏 JSON 与毒丸 URL 防污染、`ErrCompacted` 全量重建清僵尸、断流重连与 `ctx` 退出零泄漏（`internal/discovery/watcher_test.go`），以及真实 HTTP/SSE 长流保活 + 热换代代次隔离端到端测试（`internal/gateway/dynamic_test.go`）。
- **流式转发与故障恢复**：SSE 首包即时刷新、客户端取消传播与槽位回收（`make demo`）、上游 200 后静默卡死读空闲超时回收、慢客户端阻塞写超时剔除与健康长流保活（`internal/gateway/timeout_test.go`）、SSE 跨分片 / UTF-8 / 多行 `data:` / 超长行防 OOM 旁路解析（`internal/proxy/sse_inspector_test.go`）。
- **生命周期**：配置优先级与环境变量覆盖测试、优雅退出排空与超时强制关闭连接测试。

## 后续演进方向

- 主动探活、熔断器（Half-Open 限量探测）与首次派发前故障转移
- 多租户身份与模型授权、每租户 RPM 令牌桶与并发隔离
- 跨协议适配（OpenAI → Anthropic）或推理引擎指标感知调度
- Prometheus 低基数指标观测与端到端压测归因

## 技术栈

- CLI：[cobra](https://github.com/spf13/cobra) + [pflag](https://github.com/spf13/pflag)
- 配置：[viper](https://github.com/spf13/viper) + YAML
- 日志：[zap](https://github.com/uber-go/zap)
- 服务发现：[etcd/client/v3](https://github.com/etcd-io/etcd)
- HTTP：[gin](https://github.com/gin-gonic/gin) + 标准库 `net/http`
