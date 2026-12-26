package scheduler

import (
	"errors"
	"sort"
)

const defaultEndpointLimit = 64 // 未配置单实例 max_concurrent 时的默认并发上限

var (
	// ErrModelNotFound 表示请求的模型未在路由表中配置，且未设置兜底上游（网关映射为 404）。
	ErrModelNotFound = errors.New("model not found")
	// ErrNoAvailableEndpoint 表示模型已配置，但池内所有候选实例均已满载或不可用（网关映射为 503）。
	ErrNoAvailableEndpoint = errors.New("no available endpoint")
)

// Endpoint 描述一个静态上游实例的成员信息与单实例并发上限。
type Endpoint struct {
	ID            string   // 上游实例唯一标识
	Models        []string // 该实例声明支持的模型名列表
	MaxConcurrent int      // 单实例最大在途并发数（<= 0 时使用 defaultEndpointLimit）
}

// SelectRequest 是调度器的输入参数，后续一致性哈希会用到 SessionID。
type SelectRequest struct {
	Model     string // 本次请求期望调用的逻辑模型名
	SessionID string // 可选会话标识（来自 X-Session-ID），用于一致性哈希会话亲和
}

// Lease 表示本次调度拿到的实例租约，请求结束时必须调用 Release。
type Lease struct {
	EndpointID string // 选中的上游实例唯一标识
	Release    func() // 幂等释放函数，调用后归还该实例的 1 个并发槽位
}

// buildPools 为每个物理实例 ID 只创建一个 *endpointRuntime，再按模型名分组挂入 pools：
// 同一台机器声明多个模型时，多个模型池共享同一个 *endpointRuntime 指针，防止跨模型请求绕过单机并发上限。
// 同时通过 byID 解析出 fallback 兜底实例指针（未配置时为 nil）。
func buildPools(endpoints []Endpoint, fallback string) (map[string][]*endpointRuntime, *endpointRuntime) {
	pools := make(map[string][]*endpointRuntime)
	byID := make(map[string]*endpointRuntime, len(endpoints))

	for _, ep := range endpoints {
		limit := ep.MaxConcurrent
		if limit <= 0 {
			limit = defaultEndpointLimit
		}

		rt, ok := byID[ep.ID]
		if !ok {
			rt = &endpointRuntime{id: ep.ID, limit: limit}
			byID[ep.ID] = rt
		}

		for _, model := range ep.Models {
			pools[model] = append(pools[model], rt)
		}
	}

	var fallbackRT *endpointRuntime
	if len(fallback) != 0 {
		fallbackRT = byID[fallback]
		if fallbackRT == nil {
			fallbackRT = &endpointRuntime{id: fallback, limit: defaultEndpointLimit}
		}
	}

	return pools, fallbackRT
}

// sortedModelNames 返回排序后的模型名列表，供各个调度器的 Models() 共用。
func sortedModelNames(pools map[string][]*endpointRuntime) []string {
	names := make([]string, 0, len(pools))
	for name := range pools {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}
