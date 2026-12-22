// Package scheduler selects an inference endpoint without depending on HTTP frameworks.
package scheduler

import (
	"sort"
	"sync/atomic"
)

type pool struct {
	endpoints []*endpointRuntime
	next      atomic.Uint64
}

// RoundRobin holds an immutable static routing table with one counter per model.
// Dynamic membership will be supplied by discovery in a subsequent iteration.
type RoundRobin struct {
	pools    map[string]*pool
	fallback *endpointRuntime
}

func NewRoundRobin(endpoints []Endpoint, fallback string) *RoundRobin {
	rawPools, fallbackRT := buildPools(endpoints, fallback)
	pools := make(map[string]*pool, len(rawPools))
	for model, list := range rawPools {
		pools[model] = &pool{endpoints: list}
	}
	return &RoundRobin{pools: pools, fallback: fallbackRT}
}

func (s *RoundRobin) Select(req SelectRequest) (Lease, error) {
	p := s.pools[req.Model]
	if p == nil || len(p.endpoints) == 0 {
		if s.fallback == nil {
			return Lease{}, ErrModelNotFound
		}

		done, ok := s.fallback.TryAcquire()
		if !ok {
			return Lease{}, ErrNoAvailableEndpoint
		}
		return Lease{EndpointID: s.fallback.id, Release: done}, nil
	}

	n := len(p.endpoints)
	start := int((p.next.Add(1) - 1) % uint64(n))
	for offset := range n {
		rt := p.endpoints[(start+offset)%n]
		if done, ok := rt.TryAcquire(); ok {
			return Lease{EndpointID: rt.id, Release: done}, nil
		}
	}

	return Lease{}, ErrNoAvailableEndpoint
}

func (s *RoundRobin) Models() []string {
	names := make([]string, 0, len(s.pools))
	for name := range s.pools {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}
