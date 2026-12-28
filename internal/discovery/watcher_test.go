package discovery

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nexthopecoming/next-gateway/internal/scheduler"
)

type listResult struct {
	items map[string][]byte
	rev   int64
	err   error
}

type watchCall struct {
	prefix   string
	startRev int64
	ctx      context.Context
	ch       chan WatchBatch
}

// fakeStore 是线程安全的内存 KVStore，用来精确模拟 List、Watch(rev+1)、Compacted 与断流重连。
type fakeStore struct {
	mu           sync.Mutex
	listQueue    []listResult
	listCalls    int
	watchCalls   []watchCall
	watchStarted chan watchCall
}

func newFakeStore(lists ...listResult) *fakeStore {
	return &fakeStore{
		listQueue:    lists,
		watchStarted: make(chan watchCall, 16),
	}
}

func (f *fakeStore) List(_ context.Context, _ string) (map[string][]byte, int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.listCalls++
	if len(f.listQueue) == 0 {
		return nil, 0, errors.New("unexpected List call")
	}
	res := f.listQueue[0]
	if len(f.listQueue) > 1 {
		f.listQueue = f.listQueue[1:]
	}
	return maps.Clone(res.items), res.rev, res.err
}

func (f *fakeStore) Watch(ctx context.Context, prefix string, startRev int64) <-chan WatchBatch {
	call := watchCall{
		prefix:   prefix,
		startRev: startRev,
		ctx:      ctx,
		ch:       make(chan WatchBatch, 8),
	}

	f.mu.Lock()
	f.watchCalls = append(f.watchCalls, call)
	f.mu.Unlock()

	f.watchStarted <- call
	return call.ch
}

func (f *fakeStore) waitWatch(t *testing.T) watchCall {
	t.Helper()
	select {
	case call := <-f.watchStarted:
		return call
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Watch call")
		return watchCall{}
	}
}

func mustRecordJSON(t *testing.T, rec Record) []byte {
	t.Helper()
	b, err := json.Marshal(rec)
	if err != nil {
		t.Fatalf("marshal record: %v", err)
	}
	return b
}

// waitUntil 短轮询等待条件满足，避免单测里写死 time.Sleep 导致脆弱或拖慢速度。
func waitUntil(t *testing.T, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", desc)
}

// 1. 首轮全量 List：正确解码 JSON、按需继承默认超时、从本地表注入 APIKey，并跳过单条脏 JSON。
func TestWatcherSyncOnceDecodesAndInjectsAPIKey(t *testing.T) {
	store := newFakeStore(listResult{
		rev: 10,
		items: map[string][]byte{
			"/ep/ep-1": mustRecordJSON(t, Record{
				ID:            "ep-1",
				Generation:    2,
				BaseURL:       "http://127.0.0.1:9001/v1",
				Models:        []string{"m1"},
				MaxConcurrent: 8,
				Status:        "ready",
				Timeout:       "15s",
			}),
			"/ep/ep-2": mustRecordJSON(t, Record{
				ID:            "ep-2",
				Generation:    1,
				BaseURL:       "http://127.0.0.1:9002/v1",
				Models:        []string{"m2"},
				MaxConcurrent: 4,
				Status:        "ready",
			}),
			"/ep/broken": []byte("{not-json"),
		},
	})

	reg, err := scheduler.NewRegistry(scheduler.StrategyP2C, nil)
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}

	w, err := NewWatcher(
		store,
		"/ep", // 故意不带末尾斜杠，顺带验证会自动规范化为 "/ep/"
		reg.Update,
		WithDefaultTimeout(45*time.Second),
		WithStreamIdleTimeout(20*time.Second),
		WithDownstreamWriteTimeout(8*time.Second),
		WithUpstreamAPIKeys(map[string]string{"ep-1": "sk-local-secret"}),
	)
	if err != nil {
		t.Fatalf("new watcher: %v", err)
	}
	if w.prefix != "/ep/" {
		t.Fatalf("prefix not normalized: got %q, want %q", w.prefix, "/ep/")
	}

	if err := w.SyncOnce(context.Background()); err != nil {
		t.Fatalf("SyncOnce failed: %v", err)
	}

	// 验证 ep-1：自定义 15s 超时 + 本地 APIKey 注入 + generation=2
	l1, err := reg.Select(scheduler.SelectRequest{Model: "m1"})
	if err != nil {
		t.Fatalf("select m1: %v", err)
	}
	defer l1.Release()
	if l1.EndpointID != "ep-1" || l1.Generation != 2 || l1.Target.APIKey != "sk-local-secret" || l1.Target.Timeout != 15*time.Second {
		t.Fatalf("unexpected m1 lease: %+v", l1)
	}

	// 验证 ep-2：未填 timeout 时继承全局默认 45s，无本地密钥时 APIKey 为空
	l2, err := reg.Select(scheduler.SelectRequest{Model: "m2"})
	if err != nil {
		t.Fatalf("select m2: %v", err)
	}
	defer l2.Release()
	if l2.Target.Timeout != 45*time.Second || l2.Target.StreamIdleTimeout != 20*time.Second || l2.Target.DownstreamWriteTimeout != 8*time.Second || l2.Target.APIKey != "" {
		t.Fatalf("unexpected m2 target: %+v", l2.Target)
	}
}

// 2. 增量 Watch：严格从 rev+1 启动，按批次处理新增、同 ID 换代与删除事件。
func TestWatcherIncrementalPutUpdateDeleteAndRevOrder(t *testing.T) {
	store := newFakeStore(listResult{
		rev: 10,
		items: map[string][]byte{
			"/ep/ep-1": mustRecordJSON(t, Record{
				ID:         "ep-1",
				Generation: 1,
				BaseURL:    "http://ep1-v1",
				Models:     []string{"m1"},
			}),
		},
	})

	reg, err := scheduler.NewRegistry(scheduler.StrategyP2C, nil)
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}

	w, err := NewWatcher(store, "/ep/", reg.Update, WithBackoff(2*time.Millisecond, 10*time.Millisecond))
	if err != nil {
		t.Fatalf("new watcher: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()

	// 首次 Watch 必须严格从 List 返回的 rev+1（即 11）开始
	wc := store.waitWatch(t)
	if wc.startRev != 11 {
		t.Fatalf("first Watch startRev = %d, want 11", wc.startRev)
	}

	// 推送增量批：ep-1 换代到 gen=2，同时新增 ep-2
	wc.ch <- WatchBatch{
		Revision: 12,
		Events: []Event{
			{
				Type: EventPut,
				Key:  "/ep/ep-1",
				Value: mustRecordJSON(t, Record{
					ID:         "ep-1",
					Generation: 2,
					BaseURL:    "http://ep1-v2",
					Models:     []string{"m1"},
				}),
			},
			{
				Type: EventPut,
				Key:  "/ep/ep-2",
				Value: mustRecordJSON(t, Record{
					ID:         "ep-2",
					Generation: 1,
					BaseURL:    "http://ep2-v1",
					Models:     []string{"m2"},
				}),
			},
		},
	}

	waitUntil(t, "ep-1 gen=2 and ep-2 visible", func() bool {
		l1, err1 := reg.Select(scheduler.SelectRequest{Model: "m1"})
		if err1 != nil {
			return false
		}
		l1.Release()
		l2, err2 := reg.Select(scheduler.SelectRequest{Model: "m2"})
		if err2 != nil {
			return false
		}
		l2.Release()
		return l1.Generation == 2 && l1.Target.BaseURL == "http://ep1-v2" && l2.EndpointID == "ep-2"
	})

	// 推送删除批：移除 ep-1，确认 m1 返回 ErrModelNotFound
	wc.ch <- WatchBatch{
		Revision: 13,
		Events:   []Event{{Type: EventDelete, Key: "/ep/ep-1"}},
	}

	waitUntil(t, "ep-1 removed", func() bool {
		_, err := reg.Select(scheduler.SelectRequest{Model: "m1"})
		return errors.Is(err, scheduler.ErrModelNotFound)
	})

	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run returned %v, want context.Canceled", err)
	}
}

// 3. 脏 JSON 跳过 & 毒丸 URL 拒绝：不会污染本地 state，后续正常节点依然可以顺利发布。
func TestWatcherSkipsInvalidJSONAndPoisonURLWithoutBlockingFutureUpdates(t *testing.T) {
	store := newFakeStore(listResult{
		rev: 1,
		items: map[string][]byte{
			"/ep/ep-1": mustRecordJSON(t, Record{
				ID:      "ep-1",
				BaseURL: "http://ep1-ok",
				Models:  []string{"m1"},
			}),
		},
	})

	// 模拟 proxy.ValidateTarget：只放行 http:// 或 https://
	validator := func(ep scheduler.Endpoint) error {
		if !strings.HasPrefix(ep.Target.BaseURL, "http://") && !strings.HasPrefix(ep.Target.BaseURL, "https://") {
			return errors.New("invalid scheme")
		}
		return nil
	}

	reg, err := scheduler.NewRegistry(scheduler.StrategyP2C, nil, scheduler.WithValidator(validator))
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}

	w, err := NewWatcher(store, "/ep/", reg.Update, WithBackoff(2*time.Millisecond, 10*time.Millisecond))
	if err != nil {
		t.Fatalf("new watcher: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()

	wc := store.waitWatch(t)

	// 批次 1：含 1 条脏 JSON + 1 条正常 ep-2 → 脏 JSON 被跳过，ep-2 正常上线
	wc.ch <- WatchBatch{
		Revision: 2,
		Events: []Event{
			{Type: EventPut, Key: "/ep/bad-json", Value: []byte("{invalid")},
			{Type: EventPut, Key: "/ep/ep-2", Value: mustRecordJSON(t, Record{
				ID:      "ep-2",
				BaseURL: "http://ep2-ok",
				Models:  []string{"m2"},
			})},
		},
	}

	waitUntil(t, "ep-2 applied despite bad json", func() bool {
		l, err := reg.Select(scheduler.SelectRequest{Model: "m2"})
		if err != nil {
			return false
		}
		l.Release()
		return true
	})

	// 批次 2：合法 JSON 但 URL 非法（ftp://）→ Registry 拒绝，Watcher 丢弃该次副本，不污染 w.state
	wc.ch <- WatchBatch{
		Revision: 3,
		Events: []Event{
			{Type: EventPut, Key: "/ep/poison", Value: mustRecordJSON(t, Record{
				ID:      "poison",
				BaseURL: "ftp://bad-url",
				Models:  []string{"m-poison"},
			})},
		},
	}

	// 批次 3：紧接着上线正常 ep-3 → 如果 w.state 没被毒丸污染，ep-3 必须能正常生效
	wc.ch <- WatchBatch{
		Revision: 4,
		Events: []Event{
			{Type: EventPut, Key: "/ep/ep-3", Value: mustRecordJSON(t, Record{
				ID:      "ep-3",
				BaseURL: "http://ep3-ok",
				Models:  []string{"m3"},
			})},
		},
	}

	waitUntil(t, "ep-3 applied cleanly after poison batch", func() bool {
		l, err := reg.Select(scheduler.SelectRequest{Model: "m3"})
		if err != nil {
			return false
		}
		l.Release()
		return true
	})

	if _, err := reg.Select(scheduler.SelectRequest{Model: "m-poison"}); !errors.Is(err, scheduler.ErrModelNotFound) {
		t.Fatalf("poison endpoint should not be routable, got err=%v", err)
	}

	cancel()
	<-done
}

// 4. ErrCompacted 全量自愈：触发重新 List，彻底清掉断网期间被删除的僵尸节点，并从新 rev+1 续接 Watch。
func TestWatcherCompactedTriggersFullResyncAndRemovesStaleEndpoints(t *testing.T) {
	store := newFakeStore(
		// 第 1 次全量 List（rev=10）：包含 ep-stale
		listResult{
			rev: 10,
			items: map[string][]byte{
				"/ep/ep-stale": mustRecordJSON(t, Record{
					ID:      "ep-stale",
					BaseURL: "http://stale",
					Models:  []string{"m-stale"},
				}),
			},
		},
		// 第 2 次 Compact 后全量重建（rev=50）：ep-stale 已被删，只有新节点 ep-fresh
		listResult{
			rev: 50,
			items: map[string][]byte{
				"/ep/ep-fresh": mustRecordJSON(t, Record{
					ID:      "ep-fresh",
					BaseURL: "http://fresh",
					Models:  []string{"m-fresh"},
				}),
			},
		},
	)

	reg, err := scheduler.NewRegistry(scheduler.StrategyP2C, nil)
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}

	w, err := NewWatcher(store, "/ep/", reg.Update, WithBackoff(2*time.Millisecond, 10*time.Millisecond))
	if err != nil {
		t.Fatalf("new watcher: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()

	// 第 1 轮 Watch(11) 收到 Compacted 信号
	wc1 := store.waitWatch(t)
	if wc1.startRev != 11 {
		t.Fatalf("wc1.startRev = %d, want 11", wc1.startRev)
	}
	wc1.ch <- WatchBatch{Compacted: true}

	// 应自动触发第 2 次 List(rev=50)，并立刻用 startRev=51 开启第 2 轮 Watch
	wc2 := store.waitWatch(t)
	if wc2.startRev != 51 {
		t.Fatalf("wc2.startRev = %d, want 51", wc2.startRev)
	}

	// 确认第 1 轮 Watch 的子 ctx 已被取消（无协程泄漏）
	if wc1.ctx.Err() == nil {
		t.Fatal("expected old watch ctx to be canceled after compaction")
	}

	// 验证僵尸节点 ep-stale 已被彻底清除，ep-fresh 正常生效
	if _, err := reg.Select(scheduler.SelectRequest{Model: "m-stale"}); !errors.Is(err, scheduler.ErrModelNotFound) {
		t.Fatalf("stale endpoint still present: err=%v", err)
	}
	l, err := reg.Select(scheduler.SelectRequest{Model: "m-fresh"})
	if err != nil {
		t.Fatalf("fresh endpoint missing: %v", err)
	}
	l.Release()

	cancel()
	<-done
}

// 5. Watch 断流报错 + ctx 取消：退避后从原游标重连，且退出时及时取消子 ctx 无泄漏。
func TestWatcherReconnectsOnErrorAndExitsOnCancel(t *testing.T) {
	store := newFakeStore(listResult{
		rev:   20,
		items: map[string][]byte{},
	})

	reg, err := scheduler.NewRegistry(scheduler.StrategyP2C, nil)
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}

	w, err := NewWatcher(store, "/ep/", reg.Update, WithBackoff(2*time.Millisecond, 10*time.Millisecond))
	if err != nil {
		t.Fatalf("new watcher: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()

	// 第 1 轮 Watch(21) 模拟网络中断报错
	wc1 := store.waitWatch(t)
	if wc1.startRev != 21 {
		t.Fatalf("wc1.startRev = %d, want 21", wc1.startRev)
	}
	wc1.ch <- WatchBatch{Err: errors.New("stream broken")}

	// 退避重连后仍应从 21 续接（不丢事件），且不触发多余的全量 List
	wc2 := store.waitWatch(t)
	if wc2.startRev != 21 {
		t.Fatalf("wc2.startRev = %d, want 21", wc2.startRev)
	}
	if wc1.ctx.Err() == nil {
		t.Fatal("expected broken watch ctx to be canceled")
	}

	// 取消外层 ctx：Run 必须快速返回 context.Canceled 且取消当前子 watchCtx
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run returned %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Watcher.Run did not exit promptly after context cancel")
	}
	if wc2.ctx.Err() == nil {
		t.Fatal("expected active watch ctx to be canceled on shutdown")
	}
}
