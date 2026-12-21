package scheduler

import "testing"

func TestPickTwo(t *testing.T) {
	a := &endpointRuntime{inflight: 50, limit: 100}
	b := &endpointRuntime{inflight: 20, limit: 30}
	c := &endpointRuntime{inflight: 60, limit: 200}
	if _, ok := pickTwo(nil); ok {
		t.Fatal("empty pool")
	}
	for _, tc := range []struct {
		name string
		pool []*endpointRuntime
		want *endpointRuntime
	}{
		{"single", []*endpointRuntime{a}, a},
		{"AB", []*endpointRuntime{a, b}, a},
		{"AC", []*endpointRuntime{a, c}, c},
		{"BC", []*endpointRuntime{b, c}, c},
		{"disabled", []*endpointRuntime{{limit: 0}, a}, a},
	} {
		i, ok := pickTwo(tc.pool)
		if !ok || tc.pool[i] != tc.want {
			t.Errorf("%s: got index %d, ok=%v", tc.name, i, ok)
		}
	}
}
