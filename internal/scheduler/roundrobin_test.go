package scheduler_test

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/nexthopecoming/next-gateway/internal/scheduler"
)

func TestSelectionAndFallback(t *testing.T) {
	s := scheduler.NewRoundRobin([]scheduler.Endpoint{{ID: "a", Models: []string{"m"}}, {ID: "b", Models: []string{"m", "n"}}}, "fallback")
	for _, want := range []string{"a", "b", "a", "b"} {
		lease, err := s.Select(scheduler.SelectRequest{Model: "m"})
		if err != nil || lease.EndpointID != want {
			t.Fatalf("got %q err=%v want %q", lease.EndpointID, err, want)
		}
		lease.Release()
	}

	lease, err := s.Select(scheduler.SelectRequest{Model: "missing"})
	if err != nil || lease.EndpointID != "fallback" {
		t.Fatalf("fallback missing: got %q err=%v", lease.EndpointID, err)
	}
	lease.Release()

	if _, err := scheduler.NewRoundRobin(nil, "").Select(scheduler.SelectRequest{Model: "missing"}); !errors.Is(err, scheduler.ErrModelNotFound) {
		t.Fatalf("want ErrModelNotFound, got %v", err)
	}
}

func TestConcurrentSelection(t *testing.T) {
	s := scheduler.NewRoundRobin([]scheduler.Endpoint{{ID: "a", Models: []string{"m"}}, {ID: "b", Models: []string{"m"}}}, "")
	var a, b atomic.Int64
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				lease, err := s.Select(scheduler.SelectRequest{Model: "m"})
				if err != nil {
					t.Errorf("select failed: %v", err)
					continue
				}
				switch lease.EndpointID {
				case "a":
					a.Add(1)
				case "b":
					b.Add(1)
				default:
					t.Errorf("invalid endpoint %q", lease.EndpointID)
				}
				lease.Release()
			}
		}()
	}
	wg.Wait()
	if a.Load() != 800 || b.Load() != 800 {
		t.Fatalf("unbalanced routing: %d/%d", a.Load(), b.Load())
	}
}
