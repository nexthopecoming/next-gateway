// Package scheduler selects an inference endpoint without depending on HTTP frameworks.
package scheduler

import (
	"sort"
	"sync/atomic"
)

// Endpoint describes membership, not transport credentials or health telemetry.
type Endpoint struct {
	ID     string
	Models []string
}

type pool struct {
	ids  []string
	next atomic.Uint64
}

// RoundRobin holds an immutable static routing table with one counter per model.
// Dynamic membership will be supplied by discovery in a subsequent iteration.
type RoundRobin struct {
	pools    map[string]*pool
	fallback string
}

func NewRoundRobin(endpoints []Endpoint, fallback string) *RoundRobin {
	s := &RoundRobin{pools: make(map[string]*pool), fallback: fallback}
	for _, endpoint := range endpoints {
		for _, model := range endpoint.Models {
			p := s.pools[model]
			if p == nil {
				p = &pool{}
				s.pools[model] = p
			}
			p.ids = append(p.ids, endpoint.ID)
		}
	}
	return s
}

func (s *RoundRobin) Select(model string) (string, bool) {
	p := s.pools[model]
	if p == nil {
		return s.fallback, s.fallback != ""
	}
	index := (p.next.Add(1) - 1) % uint64(len(p.ids))
	return p.ids[index], true
}

func (s *RoundRobin) Models() []string {
	names := make([]string, 0, len(s.pools))
	for name := range s.pools {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}
