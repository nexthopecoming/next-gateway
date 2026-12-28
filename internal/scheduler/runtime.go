package scheduler

import "sync"

// endpointRuntime 记录当前网关副本对单个上游实例的实时并发占用。
// 采用实例级短锁（而非单原子 CAS），是为了后续在同一临界区内联合原子校验 draining/healthy/熔断探测名额；
// 锁内只做纳秒级内存判断，绝不执行网络 I/O。
type endpointRuntime struct {
	id         string // 实例唯一标识，创建后只读
	generation uint64 // 实例第几代（只读）

	mu       sync.Mutex // 保护 inflight、limit 及排空/健康状态
	inflight int        // 当前已选中该实例且尚未结束的请求数（包含进行中的 SSE 长流）
	limit    int        // 单实例并发上限（受 mu 保护，同代更新时可热调整）；<= 0 表示不可接流
	ready    bool       // 是否接流（可随状态在 true/false 之间来回切换）
	draining bool       // 是否进入排空下线态（一旦置为 true 不可逆，拒绝新流量）
}

// newEndpointRuntime 初始化一个默认就绪（ready=true）的新代实例运行态。
func newEndpointRuntime(id string, generation uint64, limit int) *endpointRuntime {
	return &endpointRuntime{id: id, generation: generation, limit: limit, ready: true}
}

// utilization 返回归一化负载占比（inflight / limit），供 P2C 在异构容量机器间公平排序。
// 注意：该函数返回后即释放锁，仅作启发式排序；真正派发前必须通过 TryAcquire 在锁内复核上限（防 TOCTOU）。
func (r *endpointRuntime) utilization() float64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.limit <= 0 || r.draining || !r.ready {
		return 1
	}
	return float64(r.inflight) / float64(r.limit)
}

// TryAcquire 在同一把实例短锁内复核容量并预占 1 个在途名额，满载或禁用时返回 (nil, false)。
// 成功时返回经 sync.OnceFunc 包装的幂等释放函数 done：
// 1. 仅在此处定义闭包而不执行，TryAcquire 返回即解锁，转发期间全程不持锁（不会死锁）；
// 2. 即使上层重复调用 done() 也只会扣减一次 inflight，防止计数变负或悄悄放大并发上限；
// 3. 闭包捕获原代 *endpointRuntime 指针，后续支持同 ID 换代时旧请求释放不会扣错新代计数。
func (r *endpointRuntime) TryAcquire() (func(), bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	// 不能接流的四种情况：1. 配额 <= 0（禁用）；2. 当前在途数已达到上限; 3. 已下线; 4. 暂停接流
	if r.limit <= 0 || r.inflight >= r.limit || r.draining || !r.ready {
		return nil, false
	}

	r.inflight++

	done := sync.OnceFunc(func() {
		r.mu.Lock()
		r.inflight--
		r.mu.Unlock()
	})

	return done, true
}

// Inflight 并发安全地返回当前在途请求数，供单测和可观测指标读取。
func (r *endpointRuntime) Inflight() int {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.inflight
}

// Drain 不可逆地关闭该实例的新请求准入，在途请求继续执行并在结束时正常归还槽位。
func (r *endpointRuntime) Drain() {
	r.mu.Lock()
	r.draining = true
	r.mu.Unlock()
}

// SetReady 切换该实例的就绪状态（可恢复）；若已调用 Drain，即使恢复 ready 也无法再接流。
func (r *endpointRuntime) SetReady(ready bool) {
	r.mu.Lock()
	r.ready = ready
	r.mu.Unlock()
}

// SetLimit 在不中断在途请求的前提下热更新单实例并发上限。
func (r *endpointRuntime) SetLimit(limit int) {
	r.mu.Lock()
	r.limit = limit
	r.mu.Unlock()
}
