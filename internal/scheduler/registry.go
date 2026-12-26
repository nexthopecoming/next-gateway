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

// routingSnapshot 是一份发布后完全不可变的路由快照。
type routingSnapshot struct {
	version  uint64
	selector snapshotSelector
	runtimes map[string]*endpointRuntime // 本快照活跃实例的运行态，仅在写锁内由下次 Update 读取比对
}

// RegistryOption 配置 Registry 的可选参数。
type RegistryOption func(*registryOptions)

type registryOptions struct {
	fallback  string
	validator func(Endpoint) error
	hashOpts  []ConsistentHashOption
}

func WithFallback(id string) RegistryOption {
	return func(o *registryOptions) { o.fallback = id }
}

func WithValidator(fn func(Endpoint) error) RegistryOption {
	return func(o *registryOptions) { o.validator = fn }
}

func WithConsistentHashOptions(opts ...ConsistentHashOption) RegistryOption {
	return func(o *registryOptions) { o.hashOpts = append(o.hashOpts, opts...) }
}

// Registry 管理不可变路由快照的原子发布与实例运行态的跨代生命周期。
type Registry struct {
	strategy Strategy
	fallback string
	validate func(Endpoint) error
	hashOpts []ConsistentHashOption

	updateMu sync.Mutex // 只串行化写操作（Update），读路径（Select/Models）完全无锁
	current  atomic.Pointer[routingSnapshot]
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
	// 用 r.current.Load() 拿到当前快照；若为 nil 返 ErrModelNotFound，否则调 snap.selector.Select(req)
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

	// === 阶段一：全量校验（零副作用，任一失败立刻返回，旧快照纹丝不动） ===
	seen := make(map[string]struct{}, len(endpoints))
	for _, ep := range endpoints {
		// 校验 4 件事：
		// 1) ep.ID 不能为空；
		// 2) ep.ID 不能重复（用 seen 判断）；
		// 3) ep.Status 必须是 "", StatusReady, StatusNotReady, StatusDraining 之一；
		// 4) 如果 r.validate != nil，调用 r.validate(ep) 且不能报错。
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

	// === 阶段二：后台构建新快照（Copy-on-Write） ===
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
		rt     *endpointRuntime
		limit  int
		status EndpointStatus
	}
	var reused []reusedUpdate
	var toDrain []*endpointRuntime

	for _, ep := range endpoints {
		limit := ep.MaxConcurrent
		if limit <= 0 {
			limit = defaultEndpointLimit
		}

		var rt *endpointRuntime
		// 判断 prevRuntimes[ep.ID] 是否存在：
		// - 存在且 oldRT.generation == ep.Generation：复用 oldRT，并把 {oldRT, limit, ep.Status} 追加到 reused（先别直接改，等阶段三统一生效）；
		// - 否则：newEndpointRuntime(ep.ID, ep.Generation, limit)，调用 applyStatus(rt, ep.Status)；若存在旧代 oldRT，把它追加到 toDrain。
		if oldRT, exist := prevRuntimes[ep.ID]; exist && oldRT.generation == ep.Generation {
			rt = oldRT

			reused = append(reused, reusedUpdate{
				rt:     oldRT,
				limit:  limit,
				status: ep.Status,
			})
		} else {
			// 全新实例，或者同 ID 换代了 → 一律新建一个新代 rt
			rt = newEndpointRuntime(ep.ID, ep.Generation, limit)
			applyStatus(rt, ep.Status) // 新 rt 还没挂上墙，没有任何请求能看到它，现在就能直接设状态
			if exist {
				// exist 为 true 说明原来有旧代，只是 generation 变了 → 把旧代放进 toDrain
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

	// 找出在旧快照中存在、但新列表已移除的实例，加入 toDrain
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

	// === 阶段三：刷复用状态 → 先 Drain 所有旧代/下线实例 → 原子换牌 ===
	// 1) 遍历 reused，调用 u.rt.SetLimit(u.limit) 和 applyStatus(u.rt, u.status)
	// 2) 遍历 toDrain，调用 rt.Drain()
	// 3) 调用 r.current.Store(newSnap)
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
