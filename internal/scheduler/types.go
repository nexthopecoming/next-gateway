package scheduler

import (
	"errors"
	"maps"
	"sort"
	"time"
)

const defaultEndpointLimit = 64 // 未配置单实例 max_concurrent 时的默认并发上限

var (
	// ErrModelNotFound 表示请求的模型未在路由表中配置，且未设置兜底上游（网关映射为 404）。
	ErrModelNotFound = errors.New("model not found")
	// ErrNoAvailableEndpoint 表示模型已配置，但池内所有候选实例均已满载或不可用（网关映射为 503）。
	ErrNoAvailableEndpoint = errors.New("no available endpoint")
)

// EndpointStatus 描述实例在服务发现中的声明状态；零值 "" 视为 ready，兼容静态配置。
type EndpointStatus string

const (
	StatusReady    EndpointStatus = "ready"     // 正常接流
	StatusNotReady EndpointStatus = "not_ready" // 暂时摘流（可恢复）
	StatusDraining EndpointStatus = "draining"  // 排空下线（不可逆）
)

// TargetSpec 描述单次转发所需的上游地址与超时参数（纯数据、只读，不依赖 net/http）
type TargetSpec struct {
	BaseURL                string            // 上游基础地址（含 API 前缀）
	APIKey                 string            // 发往上游的 Bearer 凭据
	Headers                map[string]string // 自定义请求头（构建时已深拷贝，运行期只读）
	Timeout                time.Duration     // 单次请求整体超时
	StreamIdleTimeout      time.Duration     // 上游流式读空闲超时
	DownstreamWriteTimeout time.Duration     // 下游单块写入超时
}

// Endpoint 描述单个上游实例（静态配置或动态发现）的成员信息与单实例并发上限。
type Endpoint struct {
	ID            string         // 上游实例唯一标识
	Generation    uint64         // 实例代数（动态换代时递增）
	Models        []string       // 该实例声明支持的模型名列表
	MaxConcurrent int            // 单实例最大在途并发数（<= 0 时使用 defaultEndpointLimit）
	Target        TargetSpec     // 该实例对应的转发目标配置
	Status        EndpointStatus // 实例状态
}

// SelectRequest 是调度器的输入参数，后续一致性哈希会用到 SessionID。
type SelectRequest struct {
	Model     string // 本次请求期望调用的逻辑模型名
	SessionID string // 可选会话标识（来自 X-Session-ID），用于一致性哈希会话亲和
}

// member 把可变运行态 rt 与本快照不可变目标配置 target 绑定在一起：
// 同代热更新地址/Header/超时时可复用旧 rt 保留 inflight，同时无锁读取新快照的 target。
type member struct {
	rt     *endpointRuntime // 指向该代物理实例的并发与生命周期运行态
	target TargetSpec       // 本快照内只读的转发目标配置
}

// lease 基于当前成员运行态与只读目标配置构造返回给网关的数据面租约。
func (m member) lease(done func()) Lease {
	return Lease{
		EndpointID: m.rt.id,
		Generation: m.rt.generation,
		Target:     m.target,
		Release:    done,
	}
}

// cloneTarget 深拷贝自定义请求头 map，防止外部修改导致并发读写竞争。
func cloneTarget(t TargetSpec) TargetSpec {
	t.Headers = maps.Clone(t.Headers)
	return t
}

// Lease 表示本次调度拿到的实例租约，请求结束时必须调用 Release。
type Lease struct {
	EndpointID string     // 选中的上游实例唯一标识
	Generation uint64     // 选中时该实例的代数
	Target     TargetSpec // 选中那一刻对应的只读转发目标配置
	Release    func()     // 幂等释放函数，调用后归还该实例的 1 个并发槽位
}

// buildPools 为每个物理实例 ID 只创建一个 *endpointRuntime，再按模型名分组挂入 pools：
// 同一台机器声明多个模型时，多个模型池共享同一个 *endpointRuntime 指针，防止跨模型请求绕过单机并发上限。
// 同时通过 byID 解析出 fallback 兜底实例指针（未配置时为 nil）。
func buildPools(endpoints []Endpoint, fallback string) (map[string][]member, *member) {
	pools := make(map[string][]member)
	byID := make(map[string]member, len(endpoints))

	for _, ep := range endpoints {
		limit := ep.MaxConcurrent
		if limit <= 0 {
			limit = defaultEndpointLimit
		}

		m, ok := byID[ep.ID]
		if !ok {
			er := newEndpointRuntime(ep.ID, ep.Generation, limit)
			m.rt = er
			m.target = cloneTarget(ep.Target)
			byID[ep.ID] = m
		}

		for _, model := range ep.Models {
			pools[model] = append(pools[model], m)
		}
	}

	var fallbackMember *member
	if len(fallback) != 0 {
		if m, exist := byID[fallback]; exist {
			fallbackMember = &m
		} else {
			m = member{rt: newEndpointRuntime(fallback, 0, defaultEndpointLimit)}
			fallbackMember = &m
		}
	}

	return pools, fallbackMember
}

// sortedModelNames 返回排序后的模型名列表，供各个调度器的 Models() 共用。
func sortedModelNames(pools map[string][]member) []string {
	names := make([]string, 0, len(pools))
	for name := range pools {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}
