package scheduler

import "math/rand/v2"

// pickTwo 从候选中选出优先尝试的实例下标。调用者负责预占和满载重选。
func pickTwo(candidates []*endpointRuntime) (int, bool) {
	n := len(candidates)
	switch n {
	case 0:
		return 0, false
	case 1:
		return 0, true
	}
	i, j := rand.IntN(n), rand.IntN(n-1)
	if j >= i {
		j++
	}
	// 抽样顺序随机，平局时保留第一个。
	if candidates[j].utilization() < candidates[i].utilization() {
		return j, true
	}
	return i, true
}
