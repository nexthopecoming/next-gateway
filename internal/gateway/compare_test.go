package gateway_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nexthopecoming/next-gateway/internal/config"
)

type compareResult struct {
	strategy  string
	slowHits  int64
	fast1Hits int64
	fast2Hits int64
	okCount   int64
	busyCount int64 // 503 次数
	p50       time.Duration
	p95       time.Duration
	totalTime time.Duration
}

func runCompareScenario(t *testing.T, strategy string) compareResult {
	t.Helper()

	var slowHits, fast1Hits, fast2Hits atomic.Int64
	makeMock := func(delay time.Duration, counter *atomic.Int64) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			counter.Add(1)
			select {
			case <-time.After(delay):
			case <-r.Context().Done():
				return
			}
			_, _ = io.WriteString(w, "ok")
		}
	}

	fast1 := httptest.NewServer(makeMock(20*time.Millisecond, &fast1Hits))
	defer fast1.Close()
	fast2 := httptest.NewServer(makeMock(20*time.Millisecond, &fast2Hits))
	defer fast2.Close()

	router := setup(t, makeMock(120*time.Millisecond, &slowHits), func(c *config.Config) {
		c.Gateway.MaxConcurrent = 64
		c.Gateway.Scheduler = strategy
		c.Gateway.Providers[0].Name = "slow"
		c.Gateway.Providers[0].MaxConcurrent = 16
		c.Gateway.Providers = append(c.Gateway.Providers,
			config.Provider{Name: "fast-1", Type: "openai", Enabled: true, BaseURL: fast1.URL + "/v1", MaxConcurrent: 16, Models: []string{"test-model"}},
			config.Provider{Name: "fast-2", Type: "openai", Enabled: true, BaseURL: fast2.URL + "/v1", MaxConcurrent: 16, Models: []string{"test-model"}},
		)
	})

	gw := httptest.NewServer(router)
	defer gw.Close()

	client := gw.Client()
	client.Timeout = 5 * time.Second

	const (
		workers   = 8
		perWorker = 15
		total     = workers * perWorker
	)

	latencies := make([]time.Duration, total)
	var seq, okCount, busyCount atomic.Int64
	var wg sync.WaitGroup

	startAll := time.Now()
	for w := range workers {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()

			for {
				idx := int(seq.Add(1) - 1)
				if idx >= total {
					break
				}
				reqStart := time.Now()
				req, err := http.NewRequest(http.MethodPost, gw.URL+"/v1/chat/completions", strings.NewReader(`{"model":"test-model"}`))
				if err != nil {
					t.Errorf("build req: %v", err)
					return
				}

				req.Header.Set("Authorization", "Bearer client-secret")
				res, err := client.Do(req)
				if err != nil {
					t.Errorf("do req: %v", err)
					continue
				}

				_, _ = io.Copy(io.Discard, res.Body)
				res.Body.Close()

				latencies[idx] = time.Since(reqStart)

				switch res.StatusCode {
				case http.StatusOK:
					okCount.Add(1)
				case http.StatusServiceUnavailable:
					busyCount.Add(1)
				default:
					t.Errorf("unexpected status: %d", res.StatusCode)
				}
			}
		}(w)
	}

	wg.Wait()
	totalTime := time.Since(startAll)

	slices.Sort(latencies)
	p50 := latencies[int(len(latencies)/2)]
	p95 := latencies[len(latencies)*95/100]

	res := compareResult{
		strategy:  strategy,
		slowHits:  slowHits.Load(),
		fast1Hits: fast1Hits.Load(),
		fast2Hits: fast2Hits.Load(),
		okCount:   okCount.Load(),
		busyCount: busyCount.Load(),
		p50:       p50,
		p95:       p95,
		totalTime: totalTime,
	}
	// 顺手验证结束后槽位无泄漏：再发 1 条探测请求必回 200
	probe := httptest.NewRecorder()
	router.ServeHTTP(probe, request(`{"model":"test-model"}`, "client-secret"))
	if probe.Code != http.StatusOK {
		t.Fatalf("%s: post-run probe got %d, possible slot leak", strategy, probe.Code)
	}

	return res
}

func TestCompareRRvsP2C(t *testing.T) {
	rr := runCompareScenario(t, config.SchedulerRoundRobin)
	p2c := runCompareScenario(t, config.SchedulerP2C)

	t.Logf("[RR] total=%v p50=%v p95=%v ok=%d 503=%d hits(slow=%d, fast1=%d, fast2=%d)",
		rr.totalTime, rr.p50, rr.p95, rr.okCount, rr.busyCount, rr.slowHits, rr.fast1Hits, rr.fast2Hits)
	t.Logf("[P2C] total=%v p50=%v p95=%v ok=%d 503=%d hits(slow=%d, fast1=%d, fast2=%d)",
		p2c.totalTime, p2c.p50, p2c.p95, p2c.okCount, p2c.busyCount, p2c.slowHits, p2c.fast1Hits, p2c.fast2Hits)

	// 空 5：断言两轮 120 个请求全部 200 成功、0 个 503
	if rr.okCount != 120 || p2c.okCount != 120 || rr.busyCount != 0 || p2c.busyCount != 0 {
		t.Fatalf("expected all 120 requests ok, rr=(%d/%d) p2c=(%d/%d)", rr.okCount, rr.busyCount, p2c.okCount, p2c.busyCount)
	}

	// 空 6：断言 P2C 打给 slow 慢节点的请求数，显著少于 RoundRobin（例如 p2c.slowHits < rr.slowHits）
	if p2c.slowHits > rr.slowHits {
		t.Fatalf("expected P2C to send fewer requests to slow instance: p2c=%d rr=%d", p2c.slowHits, rr.slowHits)
	}
}
