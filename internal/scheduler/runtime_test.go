package scheduler

import (
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
)

func TestTryAcquireBounds(t *testing.T) {
	for _, limit := range []int{0, -1} {
		r := &endpointRuntime{limit: limit, ready: true}
		done, ok := r.TryAcquire()
		if ok || done != nil {
			t.Fatalf("limit=%d: excepted reject, got ok=%v done=%v", limit, ok, done == nil)
		}
		if got := r.Inflight(); got != 0 {
			t.Fatalf("limit=%d: inflight=%d, want 0", limit, got)
		}
	}

	r := &endpointRuntime{limit: 1, ready: true}

	done1, ok := r.TryAcquire()
	if ok == false || done1 == nil {
		t.Fatalf("first acquire failed: ok=%v done=%v", ok, done1 == nil)
	}
	if got := r.Inflight(); got != 1 {
		t.Fatalf("after first acquire: inflight=%d, want 1", got)
	}

	done2, ok := r.TryAcquire()
	if ok || done2 != nil {
		t.Fatalf("second acquire should fail: ok=%v done=%v", ok, done2 == nil)
	}
	if got := r.Inflight(); got != 1 {
		t.Fatalf("after release: inflight=%d, want 1", got)
	}

	done1()
	if got := r.Inflight(); got != 0 {
		t.Fatalf("after release: inflight=%d, want 0", got)
	}

	done3, ok := r.TryAcquire()
	if !ok || done3 == nil {
		t.Fatalf("re-acquire failed: ok=%v done=%v", ok, done3 == nil)
	}
	done3()
	if got := r.Inflight(); got != 0 {
		t.Fatalf("final inflight=%d, want 0", got)
	}
}

func TestTryAcquireIdempotentRelease(t *testing.T) {
	r := &endpointRuntime{limit: 2, ready: true}

	done, ok := r.TryAcquire()
	if !ok || done == nil {
		t.Fatalf("acquire failed: ok=%v doneNil=%v", ok, done == nil)
	}

	var wg sync.WaitGroup
	for range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			done()
		}()
	}

	wg.Wait()

	if got := r.Inflight(); got != 0 {
		t.Fatalf("after concurrent release: inflight=%d, want 0", got)
	}

	d1, ok := r.TryAcquire()
	if !ok || d1 == nil {
		t.Fatalf("first re-acquire failed")
	}

	d2, ok := r.TryAcquire()
	if !ok || d2 == nil {
		t.Fatalf("second re-acquire failed")
	}

	if d3, ok := r.TryAcquire(); ok || d3 != nil {
		t.Fatalf("third acquire should fail: ok=%v doneNil=%v", ok, d3 == nil)
	}

	d1()
	d2()
	if got := r.Inflight(); got != 0 {
		t.Fatalf("final inflight=%d, want 0", got)
	}
}

func TestTryAcquireConcurrentLimit(t *testing.T) {
	const limit = 5
	r := &endpointRuntime{limit: limit, ready: true}

	var active atomic.Int64
	var acquired atomic.Int64
	var wg sync.WaitGroup

	for range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				done, ok := r.TryAcquire()
				if !ok {
					continue
				}
				acquired.Add(1)

				if cur := active.Add(1); cur > limit {
					t.Errorf("concurrent active=%d exceeded limit=%d", cur, limit)
				}

				runtime.Gosched()

				active.Add(-1)
				done()
			}
		}()
	}

	wg.Wait()

	if acquired.Load() == 0 {
		t.Fatal("expected at least one successful acquire")
	}

	if got := r.Inflight(); got != 0 {
		t.Fatalf("final inflight=%d, want 0", got)
	}
}

func TestUtilization(t *testing.T) {
	r := &endpointRuntime{limit: 0, ready: true}
	if r.utilization() != 1 {
		t.Fatalf("endpointRuntime limit 0 utilization error, want 1, got = %f", r.utilization())
	}

	r = &endpointRuntime{limit: 4, ready: true}
	if r.utilization() != 0 {
		t.Fatalf("endpointRuntime limit 4 utilization error, want 0, got = %f", r.utilization())
	}
	d1, ok := r.TryAcquire()
	if !ok || d1 == nil {
		t.Fatalf("first acquire failed: ok=%v done=%v", ok, d1 == nil)
	}

	d2, ok := r.TryAcquire()
	if !ok || d2 == nil {
		t.Fatalf("second acquire failed: ok=%v done=%v", ok, d2 == nil)
	}

	if r.utilization() != 0.5 {
		t.Fatalf("endpointRuntime limit 4 utilization error, want 0.5, got = %f", r.utilization())
	}

	d3, ok := r.TryAcquire()
	if !ok || d3 == nil {
		t.Fatalf("third acquire failed: ok=%v done=%v", ok, d3 == nil)
	}

	d4, ok := r.TryAcquire()
	if !ok || d4 == nil {
		t.Fatalf("forth acquire failed: ok=%v done=%v", ok, d4 == nil)
	}

	if r.utilization() != 1 {
		t.Fatalf("endpointRuntime limit 4 utilization error, want 1, got = %f", r.utilization())
	}

	d1()
	d2()
	d3()
	d4()

	if r.utilization() != 0 {
		t.Fatalf("endpointRuntime limit 4 utilization error, want 0, got = %f", r.utilization())
	}
}

func TestTryAcquireDrainStopsNewAdmissions(t *testing.T) {
	r := &endpointRuntime{limit: 2, ready: true}
	d1, ok := r.TryAcquire()
	if !ok {
		t.Fatalf("first acquire failed, want success")
	}
	r.Drain()
	_, ok = r.TryAcquire()
	if ok {
		t.Fatalf("drain acquire success, want failed")
	}
	if r.utilization() != 1 {
		t.Fatalf("utilization want 1, got %f", r.utilization())
	}
	d1()
	if r.Inflight() != 0 {
		t.Fatalf("inflight want 0, got %d", r.Inflight())
	}
}

func TestTryAcquireReadyToggle(t *testing.T) {
	r := &endpointRuntime{limit: 2, ready: true}
	r.SetReady(false)
	d1, ok := r.TryAcquire()
	if ok {
		t.Fatalf("set ready false can't acquire")
	}
	r.SetReady(true)
	d1, ok = r.TryAcquire()
	if !ok {
		t.Fatalf("set ready true should acquire")
	}
	d1()

	r.Drain()
	r.SetReady(true)
	d1, ok = r.TryAcquire()
	if ok {
		t.Fatalf("drain false can't acquire")
	}
}
