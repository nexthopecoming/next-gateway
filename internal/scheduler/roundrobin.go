// Package scheduler 提供不依赖 HTTP 框架的上游实例调度与单实例并发租约管理。
package scheduler

import (
	"sort"
	"sync/atomic"
)

type pool struct {
	endpoints []member      // 该模型下所有候选实例的运行态列表
	next      atomic.Uint64 // 每个模型独立的原子轮询计数器
}

// RoundRobin 持有按模型分组的静态路由表，每个模型独立原子计数轮询，作为负载调度对照基线。
// 单实例满载时会按环顺序尝试池内下一实例，避免盲目穿透单机上限。
type RoundRobin struct {
	pools    map[string]*pool // 按模型名索引的轮询池集合
	fallback *member          // 未命中模型时的可选兜底实例运行态（未配置为 nil）
}

// NewRoundRobin 构建轮询调度器；同一物理实例跨模型共享同一个 *endpointRuntime。
func NewRoundRobin(endpoints []Endpoint, fallback string) *RoundRobin {
	rawPools, fallbackMember := buildPools(endpoints, fallback)
	return newRoundRobinFromPools(rawPools, fallbackMember)
}

// Select 按原子递增序号选定起点，并在单实例满载时在池内有界顺延最多一圈。
func (s *RoundRobin) Select(req SelectRequest) (Lease, error) {
	p := s.pools[req.Model]
	if p == nil || len(p.endpoints) == 0 {
		if s.fallback == nil {
			return Lease{}, ErrModelNotFound
		}

		done, ok := s.fallback.rt.TryAcquire()
		if !ok {
			return Lease{}, ErrNoAvailableEndpoint
		}
		return s.fallback.lease(done), nil
	}

	n := len(p.endpoints)
	// Add(1)-1 让首个请求从下标 0 开始，随后在池内最多尝试一圈
	start := int((p.next.Add(1) - 1) % uint64(n))

	for offset := range n {
		member := p.endpoints[(start+offset)%n]
		if done, ok := member.rt.TryAcquire(); ok {
			return member.lease(done), nil
		}
	}

	return Lease{}, ErrNoAvailableEndpoint
}

// Models 返回排序后的模型列表新切片（防止调用方修改内部状态）。
func (s *RoundRobin) Models() []string {
	names := make([]string, 0, len(s.pools))
	for name := range s.pools {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func newRoundRobinFromPools(rawPools map[string][]member, fallback *member) *RoundRobin {
	pools := make(map[string]*pool, len(rawPools))
	for model, list := range rawPools {
		pools[model] = &pool{endpoints: list}
	}

	return &RoundRobin{pools: pools, fallback: fallback}
}
