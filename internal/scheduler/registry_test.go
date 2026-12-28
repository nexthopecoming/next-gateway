package scheduler

import (
	"errors"
	"fmt"
	"sync"
	"testing"
)

func testEndpoint(id string, gen uint64, limit int, baseURL string, status EndpointStatus) Endpoint {
	return Endpoint{
		ID:            id,
		Generation:    gen,
		Models:        []string{"m"},
		MaxConcurrent: limit,
		Status:        status,
		Target:        TargetSpec{BaseURL: baseURL},
	}
}

// 同 ID 同代热更新：保留旧 inflight 计数，同时新请求立刻拿到新 Target。
func TestRegistrySameGenUpdatePreservesInflight(t *testing.T) {
	reg, err := NewRegistry(StrategyP2C, []Endpoint{
		testEndpoint("ep-1", 1, 2, "http://v1", StatusReady),
	})
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}

	// 先占 1 个槽不释放（模拟在途长流）
	lease1, err := reg.Select(SelectRequest{Model: "m"})
	if err != nil {
		t.Fatalf("first select: %v", err)
	}
	defer lease1.Release()

	// 同 ID 同代（gen=1）更新 BaseURL 到 http://v2
	if err := reg.Update([]Endpoint{
		testEndpoint("ep-1", 1, 2, "http://v2", StatusReady),
	}); err != nil {
		t.Fatalf("update failed: %v", err)
	}

	if reg.Version() != 2 {
		t.Fatalf("version num want 2, get %d", reg.Version())
	}

	lease2, err := reg.Select(SelectRequest{Model: "m"})
	if err != nil {
		t.Fatalf("select failed")
	}
	defer lease2.Release()

	if lease2.Target.BaseURL != "http://v2" {
		t.Fatalf("want target version 2, but fail")
	}

	_, err = reg.Select(SelectRequest{Model: "m"})
	if !errors.Is(err, ErrNoAvailableEndpoint) {
		t.Fatalf("want ErrNoAvailableEndpoint, but get %v", err)
	}
}

// 同 ID 换代隔离：旧代长流结束 Release，绝不能误扣新代的 inflight！
func TestRegistryNewGenIsolatesOldRelease(t *testing.T) {
	reg, err := NewRegistry(StrategyP2C, []Endpoint{
		testEndpoint("ep-1", 1, 1, "http://pod-v1", StatusReady),
	})
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}

	// 占满第 1 代（limit=1）
	oldLease, err := reg.Select(SelectRequest{Model: "m"})
	if err != nil {
		t.Fatalf("old select: %v", err)
	}

	// 同 ID 换代到 gen=2
	if err := reg.Update([]Endpoint{
		testEndpoint("ep-1", 2, 1, "http://pod-v2", StatusReady),
	}); err != nil {
		t.Fatalf("update gen2: %v", err)
	}

	// 空 2：
	// (1) 立刻 Select 拿到 newLease，断言成功且 newLease.Generation == 2、BaseURL == "http://pod-v2"
	// (2) 调用 oldLease.Release()（模拟旧代 SSE 结束释放）
	// (3) 再 Select 一次，必须依然返回 ErrNoAvailableEndpoint（证明旧释放没扣错新代计数！）
	// (4) 调用 newLease.Release()，再 Select 一次应该成功拿到 gen=2（记得 Release）
	newLease, err := reg.Select(SelectRequest{Model: "m"})
	if err != nil {
		t.Fatalf("select failed")
	}

	if newLease.Generation != 2 || newLease.Target.BaseURL != "http://pod-v2" {
		t.Fatalf("new generation alloc failed")
	}
	oldLease.Release()

	_, err = reg.Select(SelectRequest{Model: "m"})
	if !errors.Is(err, ErrNoAvailableEndpoint) {
		t.Fatalf("old release affect new generation limit")
	}
	newLease.Release()

	newLease2, err := reg.Select(SelectRequest{Model: "m"})
	if err != nil {
		t.Fatalf("new generation release failed: %v", err)
	}
	defer newLease2.Release()
	if newLease2.Generation != 2 {
		t.Fatalf("new generate version want 2, got %d", newLease2.Generation)
	}
}

// 非法更新零副作用回滚：校验失败时版本号不变，且前面排在同批次里的合法实例不会被误 Drain。
func TestRegistryInvalidUpdateKeepsPreviousSnapshot(t *testing.T) {
	validator := func(ep Endpoint) error {
		if ep.Target.BaseURL == "" {
			return errors.New("empty base URL")
		}
		return nil
	}

	reg, err := NewRegistry(
		StrategyP2C,
		[]Endpoint{testEndpoint("ep-1", 1, 2, "http://ok", StatusReady)},
		WithValidator(validator),
	)
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}

	badBatches := [][]Endpoint{
		{testEndpoint("", 1, 2, "http://ok", StatusReady)},                                                           // 空 ID
		{testEndpoint("ep-1", 1, 2, "http://ok", StatusReady), testEndpoint("ep-1", 1, 2, "http://ok", StatusReady)}, // 重复 ID
		{testEndpoint("ep-1", 1, 2, "http://ok", EndpointStatus("broken"))},                                          // 非法状态
		// 故意把 ep-1 改成 StatusDraining，后面跟一个 BaseURL 为空的非法节点，验证阶段一不会提前把 ep-1 改坏！
		{testEndpoint("ep-1", 1, 2, "http://ok", StatusDraining), testEndpoint("ep-2", 1, 2, "", StatusReady)},
	}

	// 遍历 badBatches 调 reg.Update(batch)，断言每次都返回 err != nil；
	// 循环结束后断言 reg.Version() 仍是 1，且 reg.Select 依然能正常拿到 ep-1（BaseURL == "http://ok"）
	for _, v := range badBatches {
		if err := reg.Update(v); err == nil {
			t.Fatalf("err status don't check")
		}
	}
	if reg.Version() != 1 {
		t.Fatalf("version want 1, but get %d", reg.Version())
	}
	lease, err := reg.Select(SelectRequest{Model: "m"})
	if err != nil {
		t.Fatalf("select failed: %v", err)
	}
	defer lease.Release()
	if lease.EndpointID != "ep-1" || lease.Target.BaseURL != "http://ok" {
		t.Fatalf("unexpected lease after rollback: %+v", lease)
	}
}

// NotReady 可恢复 + 下线自动 Drain 不可逆（白盒验证旧 rt 已被打烊）。
func TestRegistryRemoveDrainsAndReadyToggle(t *testing.T) {
	reg, err := NewRegistry(StrategyRoundRobin, []Endpoint{
		testEndpoint("ep-1", 1, 2, "http://v1", StatusReady),
	})
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}

	// (1) Update 把 ep-1 改成 StatusNotReady → Select 返回 ErrNoAvailableEndpoint
	// (2) Update 把 ep-1 改回 StatusReady → Select 成功（记得 Release）
	// (3) 白盒取出当前旧 rt：oldRT := reg.current.Load().runtimes["ep-1"]
	// (4) Update(nil) 移除全部实例 → Select 返回 ErrModelNotFound，且直接调 oldRT.TryAcquire() 必须返回 false
	if err := reg.Update([]Endpoint{testEndpoint("ep-1", 1, 2, "http://ok", StatusNotReady)}); err != nil {
		t.Fatalf("update not_ready: %v", err)
	}
	_, err = reg.Select(SelectRequest{Model: "m"})
	if !errors.Is(err, ErrNoAvailableEndpoint) {
		t.Fatalf("want ErrNoAvailableEndpoint, got %v", err)
	}

	if err := reg.Update([]Endpoint{testEndpoint("ep-1", 1, 2, "http://ok", StatusReady)}); err != nil {
		t.Fatalf("update ready: %v", err)
	}
	lease, err := reg.Select(SelectRequest{Model: "m"})
	if err != nil {
		t.Fatalf("select failed: %v", err)
	}
	lease.Release()

	oldRT := reg.current.Load().runtimes["ep-1"]
	if err := reg.Update(nil); err != nil {
		t.Fatalf("update empty: %v", err)
	}

	_, err = reg.Select(SelectRequest{Model: "m"})
	if !errors.Is(err, ErrModelNotFound) {
		t.Fatalf("select want ErrModelNotFound, got %v", err)
	}

	if _, ok := oldRT.TryAcquire(); ok {
		t.Fatalf("old rt TryAcquire want false after drain")
	}
}

// 高并发读写热切换 -race 压测：16 个读协程 + 1 个写协程高频换代/增删/改状态。
func TestRegistryConcurrentReadsAndHotSwap(t *testing.T) {
	reg, err := NewRegistry(StrategyConsistentHash, []Endpoint{
		testEndpoint("ep-1", 1, 16, "http://ep1-v1", StatusReady),
		testEndpoint("ep-2", 1, 16, "http://ep2-v1", StatusReady),
	})
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup

	// 16 个读协程持续无锁读快照、占槽、释放、查模型列表
	for id := range 16 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			session := fmt.Sprintf("sess-%d", worker%4)
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}

				sid := session
				if i%3 == 0 {
					sid = "" // 顺带压测无 SessionID 回退 P2C 的路径
				}

				lease, err := reg.Select(SelectRequest{Model: "m", SessionID: sid})
				if err == nil {
					if lease.Target.BaseURL == "" {
						t.Errorf("empty BaseURL in lease: %+v", lease)
					}
					lease.Release()
				} else if !errors.Is(err, ErrNoAvailableEndpoint) {
					t.Errorf("unexpected select error: %v", err)
				}

				if i%10 == 0 {
					_ = reg.Models()
				}
			}
		}(id)
	}

	// 主协程连续执行 50 次多节点全量热更新：
	// - ep-1 每次换代（gen 递增）并切换 URL；
	// - ep-2 同代保持复用，在 Ready / NotReady 之间交替切换；
	// - ep-3 偶数轮上线、奇数轮下线，压测一致性哈希环扩缩容。
	for i := 1; i <= 50; i++ {
		ep2Status := StatusReady
		if i%2 == 1 {
			ep2Status = StatusNotReady
		}

		batch := []Endpoint{
			testEndpoint("ep-1", uint64(i+1), 16, fmt.Sprintf("http://ep1-v%d", i+1), StatusReady),
			testEndpoint("ep-2", 1, 16, fmt.Sprintf("http://ep2-v%d", i+1), ep2Status),
		}
		if i%2 == 0 {
			batch = append(batch, testEndpoint("ep-3", 1, 16, "http://ep3-v1", StatusReady))
		}

		if err := reg.Update(batch); err != nil {
			t.Fatalf("update round %d: %v", i, err)
		}
	}

	close(stop)
	wg.Wait()

	// 所有读协程退出后，确认当前活跃快照中每个实例的 inflight 都严格归零（无槽位泄漏）。
	for id, rt := range reg.current.Load().runtimes {
		if got := rt.Inflight(); got != 0 {
			t.Fatalf("endpoint %s leaked inflight: got %d, want 0", id, got)
		}
	}

}
