APP_NAME   := next-gateway
MODULE     := github.com/nexthopecoming/next-gateway
MAIN_PKG   := ./cmd/gateway
BIN_DIR    := bin

VERSION    ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT     := $(shell git rev-parse --short HEAD 2>/dev/null || echo none)
BUILD_DATE := $(shell date -u +%Y-%m-%dT%H:%M:%SZ)

LDFLAGS := -s -w \
	-X $(MODULE)/internal/version.Version=$(VERSION) \
	-X $(MODULE)/internal/version.Commit=$(COMMIT) \
	-X $(MODULE)/internal/version.Date=$(BUILD_DATE)

.DEFAULT_GOAL := help

.PHONY: help
help: ## 显示可用命令
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2}'

.PHONY: build
build: ## 编译当前平台二进制到 bin/
	@mkdir -p $(BIN_DIR)
	CGO_ENABLED=0 go build -trimpath -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/$(APP_NAME) $(MAIN_PKG)

.PHONY: run
run: ## 本地运行（默认读取 configs/config.yaml）
	go run -ldflags "$(LDFLAGS)" $(MAIN_PKG)

.PHONY: demo
demo: ## 本机演示轮询、SSE、过载与取消恢复
	go test -count=1 -timeout 20s -v -run '^TestLocalDemo$$' ./internal/gateway

.PHONY: test
test: ## 运行单元测试
	go test -race -count=1 ./...

.PHONY: cover
cover: ## 生成测试覆盖率报告
	go test -race -coverprofile=coverage.out -covermode=atomic ./...
	go tool cover -func=coverage.out | tail -1

.PHONY: fmt
fmt: ## 格式化代码
	gofmt -l -w .

.PHONY: vet
vet: ## 静态检查
	go vet ./...

.PHONY: tidy
tidy: ## 整理依赖
	go mod tidy

.PHONY: clean
clean: ## 清理构建产物
	rm -rf $(BIN_DIR) coverage.out

.PHONY: cross
cross: ## 交叉编译 linux/amd64 与 linux/arm64
	@mkdir -p $(BIN_DIR)
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/$(APP_NAME)-linux-amd64 $(MAIN_PKG)
	CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -trimpath -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/$(APP_NAME)-linux-arm64 $(MAIN_PKG)

.PHONY: docker-build
docker-build: ## 构建 Docker 镜像
	docker build \
		-f build/docker/Dockerfile \
		--build-arg VERSION=$(VERSION) \
		--build-arg COMMIT=$(COMMIT) \
		--build-arg BUILD_DATE=$(BUILD_DATE) \
		-t $(APP_NAME):$(VERSION) .

.PHONY: docker-run
docker-run: ## 运行 Docker 镜像（映射 8080 端口）
	docker run --rm -p 8080:8080 -e NEXT_GATEWAY_LOG_LEVEL=info $(APP_NAME):$(VERSION)

.PHONY: etcd-up
etcd-up: ## 启动本地单节点 etcd（用于动态发现演示）
	docker compose -f build/docker/docker-compose.etcd.yaml up -d

.PHONY: etcd-down
etcd-down: ## 停止并清理本地单节点 etcd
	docker compose -f build/docker/docker-compose.etcd.yaml down
