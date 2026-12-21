package scheduler

import "sync"

// endpointRuntime 记录当前网关副本对一个实例的占用。limit 创建后保持不变。
type endpointRuntime struct {
	mu       sync.Mutex
	inflight int
	limit    int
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

// TODO: func (r *endpointRuntime) TryAcquire() (done func(), ok bool)
// 在同一把锁内检查上限并预占一个名额，满载返回 nil, false。
// 成功时返回一次性释放函数，可用 sync.OnceFunc 包装。
// 释放时重新加锁，转发期间不持锁。
