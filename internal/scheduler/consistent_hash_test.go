package scheduler

import (
	"errors"
	"fmt"
	"testing"
)

func TestConsistentHashDeterministicOrder(t *testing.T) {
	s1 := NewConsistentHash([]Endpoint{
		{ID: "a", Models: []string{"m"}},
		{ID: "b", Models: []string{"m"}},
		{ID: "c", Models: []string{"m"}},
	}, "")
	s2 := NewConsistentHash([]Endpoint{
		{ID: "c", Models: []string{"m"}},
		{ID: "a", Models: []string{"m"}},
		{ID: "b", Models: []string{"m"}},
	}, "")

	for i := range 100 {
		req := SelectRequest{Model: "m", SessionID: fmt.Sprintf("session-%d", i)}
		l1, err1 := s1.Select(req)
		l2, err2 := s2.Select(req)
		if err1 != nil || err2 != nil {
			t.Fatalf("select failed: err1=%v err2=%v", err1, err2)
		}
		if l1.EndpointID != l2.EndpointID {
			t.Fatalf("session %s mismatch: s1=%s s2=%s", req.SessionID, l1.EndpointID, l2.EndpointID)
		}
		l1.Release()
		l2.Release()
	}
}

func TestConsistentHashMigrationRate(t *testing.T) {
	s3 := NewConsistentHash([]Endpoint{
		{ID: "a", Models: []string{"m"}},
		{ID: "b", Models: []string{"m"}},
		{ID: "c", Models: []string{"m"}},
	}, "")
	s4 := NewConsistentHash([]Endpoint{
		{ID: "a", Models: []string{"m"}},
		{ID: "b", Models: []string{"m"}},
		{ID: "c", Models: []string{"m"}},
		{ID: "d", Models: []string{"m"}},
	}, "")

	const total = 1000
	moved := 0
	for i := range total {
		req := SelectRequest{Model: "m", SessionID: fmt.Sprintf("user-%d", i)}
		l3, err := s3.Select(req)
		if err != nil {
			t.Fatal(err)
		}
		l4, err := s4.Select(req)
		if err != nil {
			t.Fatal(err)
		}

		if l3.EndpointID != l4.EndpointID {
			moved++
			// 新增节点 d 时，迁移后的目标必须只能是 "d"！
			if l4.EndpointID != "d" {
				t.Fatalf("unexpected migration for %s: %s -> %s (want -> d)", req.SessionID, l3.EndpointID, l4.EndpointID)
			}
		}
		l3.Release()
		l4.Release()
	}

	rate := float64(moved) / float64(total)
	t.Logf("3->4 节点扩容迁移率: %.2f%% (%d/%d)", rate*100, moved, total)
	// 空 2：断言迁移率落在合理区间（例如 0.15 ~ 0.35）
	if rate < 0.15 || rate > 0.35 {
		t.Fatalf("migration rate out of expected range: %.2f%%", rate*100)
	}
}

// 3. 热点会话满载时顺时针溢流到下一台物理机，全满返 ErrNoAvailableEndpoint，释放后恢复原亲和
func TestConsistentHashHotspotSpillover(t *testing.T) {
	s := NewConsistentHash([]Endpoint{
		{ID: "a", Models: []string{"m"}, MaxConcurrent: 1},
		{ID: "b", Models: []string{"m"}, MaxConcurrent: 1},
	}, "")

	req := SelectRequest{Model: "m", SessionID: "hot-session"}
	l1, err := s.Select(req)
	if err != nil {
		t.Fatalf("first select failed: %v", err)
	}

	// 空 3：同一会话再来第 2 个并发请求，应该成功且溢流到另一台物理机（EndpointID != l1.EndpointID）
	l2, err := s.Select(req)
	if err != nil || l2.EndpointID == l1.EndpointID {
		t.Fatalf("expected spillover to another endpoint, got l1=%s l2=%s err=%v", l1.EndpointID, l2.EndpointID, err)
	}

	// 空 4：两台全满，第 3 次必须返回 ErrNoAvailableEndpoint
	if _, err := s.Select(req); !errors.Is(err, ErrNoAvailableEndpoint) {
		t.Fatalf("want ErrNoAvailableEndpoint, got %v", err)
	}

	l1.Release()
	l3, err := s.Select(req)
	if err != nil || l3.EndpointID != l1.EndpointID {
		t.Fatalf("expected affinity restored to %s, got %s err=%v", l1.EndpointID, l3.EndpointID, err)
	}
	l2.Release()
	l3.Release()
}

func TestConsistentHashEmptySessionFallbackP2C(t *testing.T) {
	s := NewConsistentHash([]Endpoint{
		{ID: "a", Models: []string{"m"}, MaxConcurrent: 2},
		{ID: "b", Models: []string{"m"}, MaxConcurrent: 2},
	}, "")

	// 占住 1 个槽后，不传 SessionID 再选 1 次，P2C 应选利用率更低（0%）的另一台
	l1, err := s.Select(SelectRequest{Model: "m"})
	if err != nil {
		t.Fatal(err)
	}

	l2, err := s.Select(SelectRequest{Model: "m"})
	if err != nil {
		t.Fatal(err)
	}

	if l1.EndpointID == l2.EndpointID {
		t.Fatalf("empty session should fall back to P2C and pick idle endpoint, both got %s", l1.EndpointID)
	}
	l1.Release()
	l2.Release()

	if _, err := s.Select(SelectRequest{Model: "missing", SessionID: "s1"}); !errors.Is(err, ErrModelNotFound) {
		t.Fatalf("want ErrModelNotFound, got %v", err)
	}
}

// 5. 验证函数选项：自定义虚拟节点数与自定义确定性哈希函数
func TestConsistentHashWithOptions(t *testing.T) {
	customHash := func(key string) uint64 {
		switch key {
		case "a#0":
			return 100
		case "b#0":
			return 200
		default:
			return 150 // 顺时针命中 b#0 (200)
		}
	}

	s := NewConsistentHash(
		[]Endpoint{
			{ID: "a", Models: []string{"m"}},
			{ID: "b", Models: []string{"m"}},
		},
		"",
		WithVNodes(1),
		WithHashFunc(customHash),
		nil,
	)

	if got := len(s.pools["m"].nodes); got != 2 {
		t.Fatalf("want 2 ring nodes (2 endpoints * 1 vnode), got %d", got)
	}

	lease, err := s.Select(SelectRequest{Model: "m", SessionID: "any"})
	if err != nil || lease.EndpointID != "b" {
		t.Fatalf("want endpoint b via custom hash, got %q err=%v", lease.EndpointID, err)
	}
	lease.Release()
}
