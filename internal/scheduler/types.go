package scheduler

import (
	"errors"
	"sort"
)

const defaultEndpointLimit = 64

var (
	ErrModelNotFound       = errors.New("model not found")
	ErrNoAvailableEndpoint = errors.New("no available endpoint")
)

// // Endpoint 描述一个静态上游实例的成员信息与单实例并发上限。
type Endpoint struct {
	ID            string
	Models        []string
	MaxConcurrent int
}

// SelectRequest 是调度器的输入参数，后续一致性哈希会用到 SessionID。
type SelectRequest struct {
	Model     string
	SessionID string
}

// Lease 表示本次调度拿到的实例租约，请求结束时必须调用 Release。
type Lease struct {
	EndpointID string
	Release    func()
}

// buildPools 为每个实例只创建一个 endpointRuntime，再按模型名分组；
// 同时解析出 fallback 对应的 endpointRuntime（未配置时为 nil）。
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
