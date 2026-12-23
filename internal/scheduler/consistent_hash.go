package scheduler

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"sort"
)

const defaultVNodes = 64

type ringNode struct {
	hash     uint64           // hash(fmt.Sprintf("%s#%d", rt.id, vnode))
	vnode    int              // 虚拟节点编号，用于哈希碰撞时稳定排序
	endpoint *endpointRuntime // 指向该物理实例唯一的 runtime
}

type hashRing struct {
	nodes     []ringNode         // 按 (hash, endpoint.id, vnode) 升序排列
	endpoints []*endpointRuntime // 物理实例列表，无 SessionID 时直接回退 selectP2C
}

type ConsistentHash struct {
	pools    map[string]*hashRing
	fallback *endpointRuntime
	vnodes   int
}

func hash64(key string) uint64 {
	// h := fnv.New64a()
	// _, _ = h.Write([]byte(key))
	// return h.Sum64()

	sum := sha256.Sum256([]byte(key))
	return binary.BigEndian.Uint64(sum[:8])
}

func buildRing(endpoints []*endpointRuntime, vnodes int) *hashRing {
	nodes := make([]ringNode, 0, len(endpoints)*vnodes)

	for _, rt := range endpoints {
		for v := range vnodes {
			vkey := fmt.Sprintf("%s#%d", rt.id, v)
			nodes = append(nodes, ringNode{
				hash:     hash64(vkey),
				vnode:    v,
				endpoint: rt,
			})
		}
	}

	// 按 (hash, endpoint.id, vnode) 升序排序，确保不同输入顺序/不同网关副本建出的环完全一致
	sort.Slice(nodes, func(i, j int) bool {
		if nodes[i].hash != nodes[j].hash {
			return nodes[i].hash < nodes[j].hash
		}

		if nodes[i].endpoint.id != nodes[j].endpoint.id {
			return nodes[i].endpoint.id < nodes[j].endpoint.id
		}

		return nodes[i].vnode < nodes[j].vnode
	})

	return &hashRing{nodes: nodes, endpoints: endpoints}
}

func NewConsistentHash(endpoints []Endpoint, fallback string) *ConsistentHash {
	rawPools, fallbackRT := buildPools(endpoints, fallback)
	pools := make(map[string]*hashRing, len(rawPools))
	for model, list := range rawPools {
		pools[model] = buildRing(list, defaultVNodes)
	}

	return &ConsistentHash{
		pools:    pools,
		fallback: fallbackRT,
		vnodes:   defaultVNodes,
	}
}

func (s *ConsistentHash) Select(req SelectRequest) (Lease, error) {
	ring := s.pools[req.Model]
	if ring == nil || len(ring.nodes) == 0 {
		// 未命中模型时的 fallback 逻辑（和 P2C.Select / RoundRobin.Select 完全一致）
		if s.fallback == nil {
			return Lease{}, ErrModelNotFound
		}

		done, ok := s.fallback.TryAcquire()
		if !ok {
			return Lease{}, ErrNoAvailableEndpoint
		}

		return Lease{EndpointID: s.fallback.id, Release: done}, nil
	}

	// 没有传 SessionID 时，直接复用 selectP2C(ring.endpoints) 回退 P2C
	if req.SessionID == "" {
		return selectP2C(ring.endpoints)
	}

	// 1. 算请求在环上的刻度（用 \x00 分隔，防止不同 model+session 拼接碰撞）
	h := hash64(req.Model + "\x00" + req.SessionID)

	// 2. 二分找第一个 >= h 的环点；若越界（等于 len(ring.nodes)）则回绕到 0
	idx := sort.Search(len(ring.nodes), func(i int) bool {
		return ring.nodes[i].hash >= h
	})
	if idx == len(ring.nodes) {
		idx = 0
	}

	// 3. 顺时针找可用物理实例（跳过已试过的物理实例，避免重复对满载机器的多个虚拟节点加锁）
	tried := make(map[*endpointRuntime]struct{}, len(ring.endpoints))
	n := len(ring.nodes)
	for offset := range n {
		rt := ring.nodes[(idx+offset)%n].endpoint
		if _, seen := tried[rt]; seen {
			continue
		}
		tried[rt] = struct{}{}

		// 尝试对 rt 调用 TryAcquire()，成功直接返回 Lease
		if done, ok := rt.TryAcquire(); ok {
			return Lease{EndpointID: rt.id, Release: done}, nil
		}

		// 所有物理实例都试过且满载，提前结束循环
		if len(tried) == len(ring.endpoints) {
			break
		}
	}

	return Lease{}, ErrNoAvailableEndpoint
}

func (s *ConsistentHash) Models() []string {
	// 返回排好序的模型名列表（参考 RoundRobin.Models()）
	names := make([]string, 0, len(s.pools))
	for name := range s.pools {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}
