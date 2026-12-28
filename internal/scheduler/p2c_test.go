package scheduler

import (
	"errors"
	"testing"
)

func TestPickTwo(t *testing.T) {
	a := &endpointRuntime{inflight: 50, limit: 100, ready: true}
	b := &endpointRuntime{inflight: 20, limit: 30, ready: true}
	c := &endpointRuntime{inflight: 60, limit: 200, ready: true}
	if _, ok := pickTwo(nil); ok {
		t.Fatal("empty pool")
	}
	for _, tc := range []struct {
		name string
		pool []member
		want *endpointRuntime
	}{
		{"single", []member{{rt: a}}, a},
		{"AB", []member{{rt: a}, {rt: b}}, a},
		{"AC", []member{{rt: a}, {rt: c}}, c},
		{"BC", []member{{rt: b}, {rt: c}}, c},
		{"disabled", []member{{rt: &endpointRuntime{limit: 0}}, {rt: a}}, a},
	} {
		i, ok := pickTwo(tc.pool)
		if !ok || tc.pool[i].rt != tc.want {
			t.Errorf("%s: got index %d, ok=%v", tc.name, i, ok)
		}
	}
}

func TestP2CSelect(t *testing.T) {
	s := NewP2C([]Endpoint{{ID: "a", Models: []string{"m"}, MaxConcurrent: 1}, {ID: "b", Models: []string{"m"}, MaxConcurrent: 1}}, "")
	lease1, err := s.Select(SelectRequest{Model: "m"})
	if err != nil {
		t.Fatalf("select failed: %v", err)
	}

	lease2, err := s.Select(SelectRequest{Model: "m"})
	if err != nil {
		t.Fatalf("select failed: %v", err)
	}

	if lease1.EndpointID == lease2.EndpointID {
		t.Fatalf("select two error")
	}

	_, err = s.Select(SelectRequest{Model: "m"})
	if !errors.Is(err, ErrNoAvailableEndpoint) {
		t.Fatalf("select done't failed: %v", err)
	}

	lease1.Release()

	lease4, err := s.Select(SelectRequest{Model: "m"})
	if err != nil {
		t.Fatalf("select failed: %v", err)
	}

	if lease4.EndpointID != lease1.EndpointID {
		t.Fatalf("lease4 endpoint don't equal lease1")
	}

	_, err = s.Select(SelectRequest{Model: "missing"})
	if !errors.Is(err, ErrModelNotFound) {
		t.Fatalf("missing fallback failed")
	}
	lease2.Release()
	lease4.Release()
}
