// Package discovery 实现基于 Watch/Revision 状态机的动态服务发现（支持全量对齐、增量续接与 Compact 重建）。
package discovery

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"sort"
	"strings"
	"time"

	"github.com/nexthopecoming/next-gateway/internal/scheduler"
	"go.uber.org/zap"
)

// EventType 表示 KV 变更事件类型（枚举值：EventPut=1、EventDelete=2）。
type EventType int

const (
	EventPut    EventType = iota + 1 // 1：新增或覆盖写入键（Value 为最新 JSON 内容）
	EventDelete                      // 2：删除键（仅携带 Key，Value 通常为空）
)

// Event 表示单条 KV 变更事件。
type Event struct {
	Type  EventType // 事件类型：EventPut（新增/更新）或 EventDelete（删除）
	Key   string    // 发生变更的完整 etcd 键路径（如 /next-gateway/v1/endpoints/ep-1）
	Value []byte    // 键对应的原始 JSON 字节内容（EventPut 时有效，EventDelete 时通常为空）
}

// WatchBatch 表示服务端推送的一批原子变更事件（同一个 etcd WatchResponse）。
type WatchBatch struct {
	Events    []Event // 本批次包含的变更事件列表
	Revision  int64   // 本批次对应的最新服务端版本号
	Compacted bool    // 为 true 表示起始版本已被 etcd 压缩（ErrCompacted），必须全量重建
	Err       error   // 非 nil 表示 Watch 流异常中断，需要退避重连
}

// KVStore 抽象底层键值存储，便于单测注入内存假存储、生产注入 etcd clientv3。
type KVStore interface {
	List(ctx context.Context, prefix string) (items map[string][]byte, rev int64, err error)
	Watch(ctx context.Context, prefix string, startRev int64) <-chan WatchBatch
}

// Record 定义存储在 etcd value 中的实例 JSON 协议（严禁包含 APIKey 等明文凭据）。
type Record struct {
	ID            string            `json:"id"`                // 上游实例唯一标识
	Generation    uint64            `json:"generation"`        // 实例代数（重建/换 IP 时递增，用于隔离新旧代计数）
	BaseURL       string            `json:"base_url"`          // 上游基础地址（如 http://127.0.0.1:9000/v1）
	Models        []string          `json:"models"`            // 该实例声明支持的逻辑模型名列表
	MaxConcurrent int               `json:"max_concurrent"`    // 单实例最大在途并发数（<= 0 时由调度器使用默认值）
	Status        string            `json:"status"`            // 实例状态："" / "ready" / "not_ready" / "draining"
	Timeout       string            `json:"timeout,omitempty"` // 单次请求整体超时字符串（如 "30s"），为空时继承全局默认值
	Headers       map[string]string `json:"headers,omitempty"` // 发往该上游时附带的自定义请求头
}

// Option 配置 Watcher 的可选参数。
type Option func(*Watcher)

// WithDefaultTimeout 配置记录未显式指定 timeout 时继承的默认请求整体超时。
func WithDefaultTimeout(d time.Duration) Option {
	return func(w *Watcher) {
		if d > 0 {
			w.defaultTimeout = d
		}
	}
}

// WithStreamIdleTimeout 配置上游流式读空闲超时。
func WithStreamIdleTimeout(d time.Duration) Option {
	return func(w *Watcher) {
		if d >= 0 {
			w.streamIdleTimeout = d
		}
	}
}

// WithDownstreamWriteTimeout 配置下游客户端单块写入超时。
func WithDownstreamWriteTimeout(d time.Duration) Option {
	return func(w *Watcher) {
		if d >= 0 {
			w.downstreamWriteTimeout = d
		}
	}
}

// WithUpstreamAPIKeys 注入按实例 ID 索引的本地上游密钥表（深拷贝防止外部并发修改）。
func WithUpstreamAPIKeys(keys map[string]string) Option {
	return func(w *Watcher) {
		w.apiKeys = maps.Clone(keys)
	}
}

// WithLogger 注入结构化日志记录器。
func WithLogger(log *zap.Logger) Option {
	return func(w *Watcher) {
		if log != nil {
			w.log = log
		}
	}
}

// WithBackoff 配置异常重连的初始退避时长与最大上限时长。
func WithBackoff(base, max time.Duration) Option {
	return func(w *Watcher) {
		if base > 0 {
			w.backoffBase = base
		}
		if max > 0 {
			w.backoffMax = max
		}
	}
}

// Watcher 维护 List(R) -> Watch(R+1) -> ErrCompacted 全量重建状态机，
// 并将最新实例列表通过 onUpdate 回调推送给 scheduler.Registry。
type Watcher struct {
	store    KVStore                          // 底层键值存储实现（单测注入内存存储，生产注入 etcd clientv3）
	prefix   string                           // 监听的 key 前缀（如 /next-gateway/v1/endpoints/）
	onUpdate func([]scheduler.Endpoint) error // 快照发布回调（通常直接注入 registry.Update）

	defaultTimeout         time.Duration     // Record 未指定 timeout 时继承的默认请求整体超时
	streamIdleTimeout      time.Duration     // 上游流式读空闲超时
	downstreamWriteTimeout time.Duration     // 下游客户端单块写入超时
	apiKeys                map[string]string // 本地按实例 ID 索引的上游 APIKey 表（深拷贝只读）
	backoffBase            time.Duration     // Watch/Sync 异常重连的初始退避时长
	backoffMax             time.Duration     // 指数退避的最大上限时长
	log                    *zap.Logger       // 结构化日志记录器

	state  map[string]scheduler.Endpoint // key 为 etcd 完整 key，方便 DELETE 直接定位删除
	rev    int64                         // 已成功处理的最新服务端 Revision
	synced bool                          // 是否已完成至少一次全量 List 对齐
}

// NewWatcher 创建动态发现 Watcher（onUpdate 通常直接传入 registry.Update）。
func NewWatcher(store KVStore, prefix string, onUpdate func([]scheduler.Endpoint) error, opts ...Option) (*Watcher, error) {
	prefix = strings.TrimSpace(prefix)
	if store == nil || prefix == "" || onUpdate == nil {
		return nil, errors.New("discovery watcher requires store, prefix and onUpdate")
	}

	// 规范化末尾斜杠，防止 etcd WithPrefix 误匹配同前缀的其它命名空间（如 /endpoints-staging/）。
	prefix = strings.TrimRight(prefix, "/") + "/"

	w := &Watcher{
		store:                  store,
		prefix:                 prefix,
		onUpdate:               onUpdate,
		defaultTimeout:         120 * time.Second,
		streamIdleTimeout:      30 * time.Second,
		downstreamWriteTimeout: 10 * time.Second,
		backoffBase:            200 * time.Millisecond,
		backoffMax:             5 * time.Second,
		log:                    zap.NewNop(),
		state:                  make(map[string]scheduler.Endpoint),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(w)
		}
	}
	return w, nil
}

// decodeEndpoint 把 etcd value 的 JSON 解析为 scheduler.Endpoint，并从本地表补齐 APIKey。
func (w *Watcher) decodeEndpoint(raw []byte) (scheduler.Endpoint, error) {
	var rec Record
	if err := json.Unmarshal(raw, &rec); err != nil {
		return scheduler.Endpoint{}, err
	}

	if len(strings.TrimSpace(rec.ID)) == 0 {
		return scheduler.Endpoint{}, errors.New("endpoint ID can't be blank")
	}

	timeout := w.defaultTimeout
	if rawTimeout := strings.TrimSpace(rec.Timeout); rawTimeout != "" {
		parsed, err := time.ParseDuration(rawTimeout)
		if err != nil || parsed <= 0 {
			return scheduler.Endpoint{}, fmt.Errorf("invalid timeout %q for endpoint %q", rec.Timeout, rec.ID)
		}
		timeout = parsed
	}

	return scheduler.Endpoint{
		ID:            rec.ID,
		Generation:    rec.Generation,
		Models:        rec.Models,
		MaxConcurrent: rec.MaxConcurrent,
		Status:        scheduler.EndpointStatus(rec.Status),
		Target: scheduler.TargetSpec{
			BaseURL:                rec.BaseURL,
			APIKey:                 w.apiKeys[rec.ID], // 从本地表补齐密钥，etcd 里不存明文
			Headers:                rec.Headers,
			Timeout:                timeout,
			StreamIdleTimeout:      w.streamIdleTimeout,
			DownstreamWriteTimeout: w.downstreamWriteTimeout,
		},
	}, nil
}

// publish 按 key 排序生成确定性切片并回调 onUpdate 发布新快照。
func (w *Watcher) publish(state map[string]scheduler.Endpoint) error {
	keys := make([]string, 0, len(state))
	for k := range state {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	endpoints := make([]scheduler.Endpoint, 0, len(keys))
	for _, k := range keys {
		endpoints = append(endpoints, state[k])
	}
	return w.onUpdate(endpoints)
}

// SyncOnce 执行一次全量前缀 List，重建本地状态并发布快照，同时记录游标 rev。
func (w *Watcher) SyncOnce(ctx context.Context) error {
	items, rev, err := w.store.List(ctx, w.prefix)
	if err != nil {
		return err
	}

	nextState := make(map[string]scheduler.Endpoint, len(items))
	for k, item := range items {
		ep, err := w.decodeEndpoint(item)
		if err != nil {
			w.log.Warn("skip invalid endpoint record", zap.String("key", k), zap.Error(err))
			continue
		}
		nextState[k] = ep
	}

	if err := w.publish(nextState); err != nil {
		w.log.Warn("publish initial routing snapshot failed", zap.Error(err))
		return err
	}

	w.state = nextState
	w.rev = rev
	w.synced = true
	return nil
}

// applyBatch 将一个 WatchBatch 的全部事件应用到副本 state，整批校验通过后再落盘并推进游标，
// 防止单条非法配置（如错误 URL）永久污染本地状态、阻断后续正常节点的上下线。
func (w *Watcher) applyBatch(batch WatchBatch) {
	nextState := maps.Clone(w.state)
	changed := false

	for _, v := range batch.Events {
		switch v.Type {
		case EventPut:
			ep, err := w.decodeEndpoint(v.Value)
			if err != nil {
				w.log.Warn("skip invalid endpoint record", zap.String("key", v.Key), zap.Error(err))
				continue
			}
			nextState[v.Key] = ep
			changed = true
		case EventDelete:
			delete(nextState, v.Key)
			changed = true
		}
	}

	if changed {
		if err := w.publish(nextState); err != nil {
			w.log.Warn("reject invalid routing snapshot, keeping previous", zap.Error(err))
		} else {
			w.state = nextState
		}
	}

	if batch.Revision > w.rev {
		w.rev = batch.Revision
	}
}

// Run 持续驱动“全量对齐 -> 从 rev+1 增量 Watch -> Compact 重建 / 断线退避重连”，直到 ctx 取消。
func (w *Watcher) Run(ctx context.Context) error {
	backoff := w.backoffBase

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		// 若尚未全量同步（首次运行，或刚刚触发了 Compacted），先全量 List 重建。
		if !w.synced {
			if err := w.SyncOnce(ctx); err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				w.log.Warn("discovery full sync failed, retrying", zap.Error(err), zap.Duration("backoff", backoff))
				if !sleepWithJitter(ctx, backoff) {
					return ctx.Err()
				}
				backoff = min(backoff*2, w.backoffMax)
				continue
			}
			backoff = w.backoffBase
		}

		// 为本轮 Watch 派生独立子 ctx，跳出内层循环时立即 cancel，防止底层监听协程泄漏。
		watchCtx, cancelWatch := context.WithCancel(ctx)
		ch := w.store.Watch(watchCtx, w.prefix, w.rev+1)

	watchLoop:
		for {
			select {
			case <-ctx.Done():
				cancelWatch()
				return ctx.Err()

			case batch, ok := <-ch:
				if !ok {
					// 1. 通道被意外关闭：释放本轮子 ctx，退避后跳回外层从 w.rev+1 重连
					cancelWatch()
					w.log.Warn("discovery watch closed, reconnecting", zap.Duration("backoff", backoff))
					if !sleepWithJitter(ctx, backoff) {
						return ctx.Err()
					}
					backoff = min(backoff*2, w.backoffMax)
					break watchLoop
				}
				if batch.Compacted {
					// 2. 历史版本已被 etcd 压缩：标为未同步，立刻跳回外层重新全量 List（无需退避）
					w.log.Warn("discovery watch compacted, triggering full resync", zap.Int64("rev", w.rev))
					w.synced = false
					cancelWatch()
					backoff = w.backoffBase
					break watchLoop
				}
				if batch.Err != nil {
					// 3. Watch 流报错中断：释放子 ctx，退避后跳回外层重连
					cancelWatch()
					w.log.Warn("discovery watch error, reconnecting", zap.Error(batch.Err), zap.Duration("backoff", backoff))
					if !sleepWithJitter(ctx, backoff) {
						return ctx.Err()
					}
					backoff = min(backoff*2, w.backoffMax)
					break watchLoop
				}

				// 4. 正常事件批：整批更新快照、推进游标，并把退避时长重置回初始值
				w.applyBatch(batch)
				backoff = w.backoffBase
			}
		}
	}
}

// sleepWithJitter 带 0.5x~1.0x 随机抖动的退避等待，避免大量网关副本同时重连打爆 etcd（惊群）。
func sleepWithJitter(ctx context.Context, d time.Duration) bool {
	jitter := d/2 + time.Duration(rand.Int64N(int64(max(d/2, 1))))
	timer := time.NewTimer(jitter)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
