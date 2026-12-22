package scheduler

import "sync"

// endpointRuntime 记录当前网关副本对一个实例的占用。limit 创建后保持不变。
type endpointRuntime struct {
	id       string
	mu       sync.Mutex
	inflight int // 当前有多少个请求已经选中该实例、且尚未结束（包含正在流式传输的 SSE）
	limit    int // 创建后只读（不变），<= 0 表示该实例不可接流（禁用/零配额）
}

// utilization 用于候选排序。真正派发前仍需重新检查容量。
func (r *endpointRuntime) utilization() float64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.limit <= 0 {
		return 1
	}
	return float64(r.inflight) / float64(r.limit)
}

func (r *endpointRuntime) TryAcquire() (func(), bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	// 不能接受请求的情况:1 零配额 2 请求数量超过配额
	if r.limit <= 0 || r.inflight >= r.limit {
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

func (r *endpointRuntime) Inflight() int {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.inflight
}
