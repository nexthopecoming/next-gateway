package scheduler

import (
	"math/rand/v2"
)

// P2C（Power of Two Choices）负载感知调度器：
// 每次随机抽取 2 个不同候选比较本地在途利用率（inflight / limit），既能在慢节点混合场景下避让高负载实例，
// 又能通过随机抽样打散多网关副本之间的决策相关性，避免新节点上线时发生惊群效应。
type P2C struct {
	pools    map[string][]member // 按模型名索引的候选实例运行态列表
	fallback *member             // 未命中模型时的可选兜底实例运行态（未配置为 nil）
}

// NewP2C 根据静态实例列表和可选兜底实例构建 P2C 调度器。
func NewP2C(endpoints []Endpoint, fallback string) *P2C {
	pools, fallbackRT := buildPools(endpoints, fallback)
	return &P2C{pools: pools, fallback: fallbackRT}
}

// pickTwo 从候选中随机抽取两个不同下标，返回利用率更低者的下标。
// 利用率排序仅作启发式优先尝试；真正占槽和 TOCTOU 防护由调用方的 TryAcquire 负责。
func pickTwo(candidates []member) (int, bool) {
	n := len(candidates)
	switch n {
	case 0:
		return 0, false
	case 1:
		return 0, true
	}

	// 无放回随机抽两个不同下标 i、j（j >= i 时加 1 跳过 i）
	i, j := rand.IntN(n), rand.IntN(n-1)
	if j >= i {
		j++
	}

	// 抽样顺序本身随机，利用率平局时直接保留第一个
	if candidates[j].rt.utilization() < candidates[i].rt.utilization() {
		return j, true
	}
	return i, true
}

// Select 为指定模型选择实例并预占并发槽，返回租约 Lease。
func (s *P2C) Select(req SelectRequest) (Lease, error) {
	candidates := s.pools[req.Model]
	if len(candidates) == 0 {
		// 未知模型：无兜底返 ErrModelNotFound (404)，有兜底则尝试占槽
		if s.fallback == nil {
			return Lease{}, ErrModelNotFound
		}

		done, ok := s.fallback.rt.TryAcquire()
		if !ok {
			return Lease{}, ErrNoAvailableEndpoint
		}

		return s.fallback.lease(done), nil
	}

	return selectP2C(candidates)
}

// Models 返回排序后的已配置模型列表快照。
func (s *P2C) Models() []string {
	return sortedModelNames(s.pools)
}

// selectP2C 抽成包内公共函数，同时供 P2C 与一致性哈希（无 SessionID 回退）复用。
func selectP2C(candidates []member) (Lease, error) {
	idx, ok := pickTwo(candidates)
	if !ok {
		return Lease{}, ErrNoAvailableEndpoint
	}

	// 1. 优先尝试 pickTwo 选出的低利用率候选
	if done, ok := candidates[idx].rt.TryAcquire(); ok {
		return candidates[idx].lease(done), nil
	}

	// 2. 若满载或并发抢输（TOCTOU），从随机起点线性扫描剩余候选最多一圈（跳过 idx）：
	// 有界退出防死循环，且随机起点避免单机满载时把溢出流量全部砸给固定右邻居。
	n := len(candidates)
	start := rand.IntN(n)
	for offset := range n {
		k := (start + offset) % n
		if k == idx {
			continue
		}
		if done, ok := candidates[k].rt.TryAcquire(); ok {
			return candidates[k].lease(done), nil
		}
	}

	return Lease{}, ErrNoAvailableEndpoint
}

func newP2CFromPools(pools map[string][]member, fallback *member) *P2C {
	return &P2C{pools: pools, fallback: fallback}
}
