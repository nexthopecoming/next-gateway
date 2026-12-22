package scheduler

import (
	"math/rand/v2"
)

type P2C struct {
	pools    map[string][]*endpointRuntime
	fallback *endpointRuntime
}

func NewP2C(endpoints []Endpoint, fallback string) *P2C {
	pools, fallbackRT := buildPools(endpoints, fallback)
	return &P2C{pools: pools, fallback: fallbackRT}
}

// pickTwo 从候选中选出优先尝试的实例下标。调用者负责预占和满载重选。
func pickTwo(candidates []*endpointRuntime) (int, bool) {
	n := len(candidates)
	switch n {
	case 0:
		return 0, false
	case 1:
		return 0, true
	}
	i, j := rand.IntN(n), rand.IntN(n-1)
	if j >= i {
		j++
	}
	// 抽样顺序随机，平局时保留第一个。
	if candidates[j].utilization() < candidates[i].utilization() {
		return j, true
	}
	return i, true
}

func (s *P2C) Select(req SelectRequest) (Lease, error) {
	candidates := s.pools[req.Model]
	if len(candidates) == 0 {
		// 没有配置fallback
		if s.fallback == nil {
			return Lease{}, ErrModelNotFound
		}

		done, ok := s.fallback.TryAcquire()
		if !ok {
			return Lease{}, ErrNoAvailableEndpoint
		}

		return Lease{EndpointID: s.fallback.id, Release: done}, nil
	}

	return selectP2C(candidates)
}

func (s *P2C) Models() []string {
	return sortedModelNames(s.pools)
}

func selectP2C(candidates []*endpointRuntime) (Lease, error) {
	idx, ok := pickTwo(candidates)
	if !ok {
		return Lease{}, ErrNoAvailableEndpoint
	}

	if done, ok := candidates[idx].TryAcquire(); ok {
		return Lease{EndpointID: candidates[idx].id, Release: done}, nil
	}

	n := len(candidates)
	start := rand.IntN(n)
	for offset := range n {
		k := (start + offset) % n
		if k == idx {
			continue
		}
		if done, ok := candidates[k].TryAcquire(); ok {
			return Lease{EndpointID: candidates[k].id, Release: done}, nil
		}
	}

	return Lease{}, ErrNoAvailableEndpoint
}
