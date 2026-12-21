package scheduler_test

import (
	"sync"
	"sync/atomic"
	"testing"

	"github.com/nexthopecoming/next-gateway/internal/scheduler"
)

func TestSelectionAndFallback(t *testing.T) {
	s := scheduler.NewRoundRobin([]scheduler.Endpoint{{ID: "a", Models: []string{"m"}}, {ID: "b", Models: []string{"m", "n"}}}, "fallback")
	for _, want := range []string{"a", "b", "a", "b"} {
		if got, ok := s.Select("m"); !ok || got != want {
			t.Fatalf("got %q want %q", got, want)
		}
	}
	if got, ok := s.Select("missing"); !ok || got != "fallback" {
		t.Fatal("fallback missing")
	}
	if _, ok := scheduler.NewRoundRobin(nil, "").Select("missing"); ok {
		t.Fatal("unknown model accepted")
	}
	models := s.Models()
	models[0] = "mutated"
	if s.Models()[0] != "m" {
		t.Fatal("model snapshot exposed mutable state")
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
				id, _ := s.Select("m")
				switch id {
				case "a":
					a.Add(1)
				case "b":
					b.Add(1)
				default:
					t.Errorf("invalid endpoint %q", id)
				}
			}
		}()
	}
	wg.Wait()
	if a.Load() != 800 || b.Load() != 800 {
		t.Fatalf("unbalanced routing: %d/%d", a.Load(), b.Load())
	}
}
