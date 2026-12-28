package scheduler

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
)

// Strategy 指定快照内使用的调度算法（不依赖 config 包，保持单向依赖）
type Strategy string

const (
	StrategyRoundRobin     Strategy = "round_robin"
	StrategyP2C            Strategy = "p2c"
	StrategyConsistentHash Strategy = "consistent_hash"
)

type snapshotSelector interface {
	Select(req SelectRequest) (Lease, error)
	Models() []string
}

// routingSnapshot 是一份发布后完全不可变的路由快照，供读路径无锁访问。
type routingSnapshot struct {
	version  uint64                      // 单调递增的快照版本号（从 1 开始）
	selector snapshotSelector            // 本快照绑定的不可变调度器（P2C / RoundRobin / ConsistentHash）
	runtimes map[string]*endpointRuntime // 本快照活跃实例的运行态，仅在写锁内由下次 Update 读取比对
}

// RegistryOption 配置 Registry 的可选参数。
type RegistryOption func(*registryOptions)

// registryOptions 汇总 Registry 的可选构造参数。
type registryOptions struct {
	fallback  string                 // 未命中模型时的可选兜底实例 ID
	validator func(Endpoint) error   // 外部注入的实例校验回调（如 proxy.ValidateTarget）
	hashOpts  []ConsistentHashOption // 透传给一致性哈希调度器的可选参数
}

// WithFallback 配置未知模型时的兜底实例 ID。
func WithFallback(id string) RegistryOption {
	return func(o *registryOptions) { o.fallback = id }
}

// WithValidator 注入实例校验函数；校验不通过时 Update 整体回滚并保留旧快照。
func WithValidator(fn func(Endpoint) error) RegistryOption {
	return func(o *registryOptions) { o.validator = fn }
}

// WithConsistentHashOptions 注入一致性哈希调度器的可调选项（虚拟节点数、哈希函数等）。
func WithConsistentHashOptions(opts ...ConsistentHashOption) RegistryOption {
	return func(o *registryOptions) { o.hashOpts = append(o.hashOpts, opts...) }
}

// Registry 管理不可变路由快照的原子发布与实例运行态的跨代生命周期。
type Registry struct {
	strategy Strategy               // 快照内使用的调度策略
	fallback string                 // 未命中模型时的兜底实例 ID
	validate func(Endpoint) error   // 发布前校验每个实例的回调函数（可选）
	hashOpts []ConsistentHashOption // 一致性哈希可选参数

	updateMu sync.Mutex                      // 只串行化写操作（Update），读路径（Select/Models）完全无锁
	current  atomic.Pointer[routingSnapshot] // 当前对外生效的不可变路由快照指针
}

// NewRegistry 创建路由注册表并用初始实例列表发布第 1 版快照。
func NewRegistry(strategy Strategy, initial []Endpoint, opts ...RegistryOption) (*Registry, error) {
	var o registryOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}

	r := &Registry{
		strategy: strategy,
		fallback: o.fallback,
		validate: o.validator,
		hashOpts: o.hashOpts,
	}

	if err := r.Update(initial); err != nil {
		return nil, err
	}
	return r, nil
}

// Select 无锁读取当前快照并委托给对应策略选址占槽。
func (r *Registry) Select(req SelectRequest) (Lease, error) {
	snapshot := r.current.Load()
	if snapshot == nil {
		return Lease{}, ErrModelNotFound
	}
	return snapshot.selector.Select(req)
}

// Models 无锁返回当前快照的模型列表。
func (r *Registry) Models() []string {
	snap := r.current.Load()
	if snap == nil {
		return nil
	}
	return snap.selector.Models()
}

// Version 返回当前已生效的快照版本号（从 1 开始单调递增）。
func (r *Registry) Version() uint64 {
	snap := r.current.Load()
	if snap == nil {
		return 0
	}
	return snap.version
}

// Update 按“先校验 → 后台 CoW 建快照 → 先 Drain 旧代再原子 Store”三阶段热更新路由。
func (r *Registry) Update(endpoints []Endpoint) error {
	r.updateMu.Lock()
	defer r.updateMu.Unlock()

	// 阶段一：全量校验（零副作用，任一失败立刻返回，旧快照与旧运行态纹丝不动）。
	seen := make(map[string]struct{}, len(endpoints))
	for _, ep := range endpoints {
		if len(ep.ID) == 0 {
			return errors.New("endpoint ID is empty")
		}
		if _, exist := seen[ep.ID]; exist {
			return fmt.Errorf("duplicate endpoint ID %q", ep.ID)
		}
		if ep.Status != "" && ep.Status != StatusReady && ep.Status != StatusNotReady && ep.Status != StatusDraining {
			return fmt.Errorf("invalid status %q for endpoint %q", ep.Status, ep.ID)
		}
		if r.validate != nil {
			if err := r.validate(ep); err != nil {
				return err
			}
		}
		seen[ep.ID] = struct{}{}
	}

	// 阶段二：后台构建全新不可变快照（Copy-on-Write），不直接修改仍在服务的旧运行态。
	prev := r.current.Load()
	var prevRuntimes map[string]*endpointRuntime
	var nextVersion uint64 = 1
	if prev != nil {
		prevRuntimes = prev.runtimes
		nextVersion = prev.version + 1
	}

	nextRuntimes := make(map[string]*endpointRuntime, len(endpoints))
	pools := make(map[string][]member)
	byID := make(map[string]member, len(endpoints))

	type reusedUpdate struct {
		rt     *endpointRuntime // 复用的旧代运行态指针
		limit  int              // 本次更新后的新并发上限
		status EndpointStatus   // 本次更新后的新就绪/排空状态
	}
	var reused []reusedUpdate
	var toDrain []*endpointRuntime

	for _, ep := range endpoints {
		limit := ep.MaxConcurrent
		if limit <= 0 {
			limit = defaultEndpointLimit
		}

		var rt *endpointRuntime
		if oldRT, exist := prevRuntimes[ep.ID]; exist && oldRT.generation == ep.Generation {
			// 同 ID 且同代：复用旧运行态保留在途 inflight，新配置推迟到阶段三统一生效。
			rt = oldRT
			reused = append(reused, reusedUpdate{
				rt:     oldRT,
				limit:  limit,
				status: ep.Status,
			})
		} else {
			// 全新实例或同 ID 换代：分配新运行态隔离计数；若存在旧代则记录到待排空名单。
			rt = newEndpointRuntime(ep.ID, ep.Generation, limit)
			applyStatus(rt, ep.Status)
			if exist {
				toDrain = append(toDrain, oldRT)
			}
		}

		nextRuntimes[ep.ID] = rt
		m := member{rt: rt, target: cloneTarget(ep.Target)}
		byID[ep.ID] = m

		for _, model := range ep.Models {
			pools[model] = append(pools[model], m)
		}
	}

	// 找出旧快照存在、但本次已下线移除的实例，统一加入待排空名单。
	for id, oldRT := range prevRuntimes {
		if _, stillPresent := nextRuntimes[id]; !stillPresent {
			toDrain = append(toDrain, oldRT)
		}
	}

	var fallbackMember *member
	if r.fallback != "" {
		if m, ok := byID[r.fallback]; ok {
			fallbackMember = &m
		}
	}

	newSnap := &routingSnapshot{
		version:  nextVersion,
		selector: r.buildSelector(pools, fallbackMember),
		runtimes: nextRuntimes,
	}

	// 阶段三：统一提交副作用并原子换牌。
	// 先对旧代与下线实例调用 Drain，再 Store 新快照，防止换牌前 1ns 拿到旧快照的读请求再向旧实例占槽。
	for _, value := range reused {
		value.rt.SetLimit(value.limit)
		applyStatus(value.rt, value.status)
	}

	for _, drain := range toDrain {
		drain.Drain()
	}

	r.current.Store(newSnap)
	return nil
}

// buildSelector 按既定策略把新快照的成员池封装为对应的不可变调度器。
func (r *Registry) buildSelector(pools map[string][]member, fallback *member) snapshotSelector {
	switch r.strategy {
	case StrategyP2C:
		return newP2CFromPools(pools, fallback)
	case StrategyConsistentHash:
		return newConsistentHashFromPools(pools, fallback, r.hashOpts...)
	default:
		return newRoundRobinFromPools(pools, fallback)
	}
}

// applyStatus 把声明态映射为 endpointRuntime 的就绪或不可逆排空状态。
func applyStatus(rt *endpointRuntime, status EndpointStatus) {
	switch status {
	case StatusNotReady:
		rt.SetReady(false)
	case StatusDraining:
		rt.Drain()
	default: // "" 或 StatusReady
		rt.SetReady(true)
	}
}
