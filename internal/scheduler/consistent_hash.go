package scheduler

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"sort"
)

const defaultVNodes = 64 // 每个物理实例的虚拟节点数，用来平滑环上分布、降低数据倾斜

type ringNode struct {
	hash   uint64 // 虚拟节点在 64 位哈希环上的刻度：hash(fmt.Sprintf("%s#%d", rt.id, vnode))
	vnode  int    // 虚拟节点编号，用于哈希碰撞时稳定排序
	member member // 指向该物理实例唯一的 runtime
}

type hashRing struct {
	nodes     []ringNode // 按 (hash, endpoint.id, vnode) 升序排列
	endpoints []member   // 物理实例列表，无 SessionID 时直接回退 selectP2C
}

// ConsistentHashOption 是构造 ConsistentHash 时使用的函数选项。
type ConsistentHashOption func(*consistentHashOptions)

// consistentHashOptions 汇总一致性哈希环的可调参数。
type consistentHashOptions struct {
	vnodes int                 // 每个物理实例的虚拟节点数
	hashFn func(string) uint64 // 确定性 64 位哈希函数
}

// WithVNodes 自定义每个物理实例的虚拟节点数（<= 0 时忽略并保持默认值）。
func WithVNodes(n int) ConsistentHashOption {
	return func(o *consistentHashOptions) {
		if n > 0 {
			o.vnodes = n
		}
	}
}

// WithHashFunc 注入自定义的确定性 64 位哈希函数（常用于单测对照或切换哈希算法）。
func WithHashFunc(fn func(string) uint64) ConsistentHashOption {
	return func(o *consistentHashOptions) {
		if fn != nil {
			o.hashFn = fn
		}
	}
}

// ConsistentHash 基于确定性虚拟节点哈希环实现池内会话亲和（Session Affinity）：
// 同一 X-Session-ID 优先路由回同一物理实例以提高引擎 KV Cache 复用概率；
// 无会话头时回退 P2C，热点实例满载时顺时针溢流至下一物理实例。
type ConsistentHash struct {
	pools    map[string]*hashRing // 按模型名索引的不可变哈希环集合
	fallback *member              // 未命中模型时的可选兜底实例运行态（未配置为 nil）
	vnodes   int                  // 每个物理实例生成的虚拟节点数量
	hashFn   func(string) uint64  // 建环与选址共用的确定性 64 位哈希函数
}

// hash64 使用 SHA-256 前 8 字节转 uint64：
// 1. 不使用 maphash（每进程随机种子会导致多副本环不一致）；
// 2. 不使用 FNV-1a（实测对短公共前缀键雪崩差，3→4 节点扩容迁移率高达 50%；SHA-256 收敛至 ~28.9%）。
func hash64(key string) uint64 {
	sum := sha256.Sum256([]byte(key))
	return binary.BigEndian.Uint64(sum[:8])
}

// buildRing 为同一模型池内的所有物理实例展开虚拟节点并排序构建不可变哈希环。
func buildRing(endpoints []member, vnodes int, hashFn func(string) uint64) *hashRing {
	nodes := make([]ringNode, 0, len(endpoints)*vnodes)

	for _, m := range endpoints {
		for v := range vnodes {
			vkey := fmt.Sprintf("%s#%d", m.rt.id, v)
			nodes = append(nodes, ringNode{
				hash:   hashFn(vkey),
				vnode:  v,
				member: m,
			})
		}
	}

	// 按 (hash, endpoint.id, vnode) 升序排序，确保不同输入顺序/不同网关副本建出的环完全一致
	sort.Slice(nodes, func(i, j int) bool {
		if nodes[i].hash != nodes[j].hash {
			return nodes[i].hash < nodes[j].hash
		}

		if nodes[i].member.rt.id != nodes[j].member.rt.id {
			return nodes[i].member.rt.id < nodes[j].member.rt.id
		}

		return nodes[i].vnode < nodes[j].vnode
	})

	return &hashRing{nodes: nodes, endpoints: endpoints}
}

// NewConsistentHash 构建一致性哈希调度器；可通过 ConsistentHashOption 覆盖默认虚拟节点数与哈希函数。
func NewConsistentHash(endpoints []Endpoint, fallback string, opts ...ConsistentHashOption) *ConsistentHash {
	rawPools, fallbackRT := buildPools(endpoints, fallback)
	return newConsistentHashFromPools(rawPools, fallbackRT, opts...)

}

// Select 根据 SessionID 在哈希环上二分选址并预占并发槽；无 SessionID 时自动回退 P2C。
func (s *ConsistentHash) Select(req SelectRequest) (Lease, error) {
	ring := s.pools[req.Model]
	if ring == nil || len(ring.nodes) == 0 {
		// 未命中模型时的 fallback 逻辑（和 P2C.Select / RoundRobin.Select 完全一致）
		if s.fallback == nil {
			return Lease{}, ErrModelNotFound
		}

		done, ok := s.fallback.rt.TryAcquire()
		if !ok {
			return Lease{}, ErrNoAvailableEndpoint
		}

		return s.fallback.lease(done), nil
	}

	// 没有传 SessionID 时，直接复用 selectP2C(ring.endpoints) 回退 P2C
	if req.SessionID == "" {
		return selectP2C(ring.endpoints)
	}

	// 1. 算请求在环上的刻度（用 \x00 分隔，防止不同 model+session 拼接碰撞）
	h := s.hashFn(req.Model + "\x00" + req.SessionID)

	// 2. 二分找第一个 >= h 的环点；若越界（等于 len(ring.nodes)）则回绕到 0
	idx := sort.Search(len(ring.nodes), func(i int) bool {
		return ring.nodes[i].hash >= h
	})
	if idx == len(ring.nodes) {
		idx = 0
	}

	// 3. 快路径：99% 正常场景首选物理实例直接占槽成功，避免每次 Select 都在堆上分配 tried map。
	first := ring.nodes[idx].member.rt
	if done, ok := first.TryAcquire(); ok {
		return ring.nodes[idx].member.lease(done), nil
	}
	if len(ring.endpoints) == 1 {
		return Lease{}, ErrNoAvailableEndpoint
	}

	// 4. 满载溢流慢路径：顺时针找下一台可用物理实例（跳过已试过的物理实例，避免对同机多个虚拟节点重复加锁）。
	tried := make(map[*endpointRuntime]struct{}, len(ring.endpoints))
	tried[first] = struct{}{}

	n := len(ring.nodes)
	for offset := 1; offset < n; offset++ {
		rt := ring.nodes[(idx+offset)%n].member.rt
		if _, seen := tried[rt]; seen {
			continue
		}
		tried[rt] = struct{}{}

		// 尝试对 rt 调用 TryAcquire()，成功直接返回 Lease
		if done, ok := rt.TryAcquire(); ok {
			return ring.nodes[(idx+offset)%n].member.lease(done), nil
		}

		// 所有物理实例都试过且满载，提前结束循环
		if len(tried) == len(ring.endpoints) {
			break
		}
	}

	return Lease{}, ErrNoAvailableEndpoint
}

// Models 返回排序后的已配置模型列表快照。
func (s *ConsistentHash) Models() []string {
	// 返回排好序的模型名列表（参考 RoundRobin.Models()）
	names := make([]string, 0, len(s.pools))
	for name := range s.pools {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func newConsistentHashFromPools(rawPools map[string][]member, fallback *member, opts ...ConsistentHashOption) *ConsistentHash {
	o := consistentHashOptions{
		vnodes: defaultVNodes,
		hashFn: hash64,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}

	pools := make(map[string]*hashRing, len(rawPools))
	for model, list := range rawPools {
		pools[model] = buildRing(list, o.vnodes, o.hashFn)
	}

	return &ConsistentHash{
		pools:    pools,
		fallback: fallback,
		vnodes:   o.vnodes,
		hashFn:   o.hashFn,
	}
}
