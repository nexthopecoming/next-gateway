// Package version 保存构建期注入的版本信息。
// 通过 -ldflags "-X .../internal/version.Version=v1.0.0" 注入。
package version

import (
	"fmt"
	"runtime"
	"runtime/debug"
)

var (
	// Version 版本号，如 v1.0.0。
	Version = "dev"
	// Commit 构建对应的 git commit。
	Commit = "none"
	// Date 构建时间，RFC3339 格式。
	Date = "unknown"
)

// Info 版本信息，可直接序列化为 /version 接口响应。
type Info struct {
	Version   string `json:"version"`    // 语义化版本号（如 v1.0.0 或 dev）
	Commit    string `json:"commit"`     // 构建对应的 Git Commit 短哈希
	Date      string `json:"date"`       // 构建时间（RFC3339 格式）
	GoVersion string `json:"go_version"` // 编译使用的 Go 工具链版本
	OS        string `json:"os"`         // 目标操作系统（GOOS）
	Arch      string `json:"arch"`       // 目标 CPU 架构（GOARCH）
}

// Get 返回当前版本信息；未通过 ldflags 注入时回退到 Go 构建信息。
func Get() Info {
	info := Info{
		Version:   Version,
		Commit:    Commit,
		Date:      Date,
		GoVersion: runtime.Version(),
		OS:        runtime.GOOS,
		Arch:      runtime.GOARCH,
	}

	bi, ok := debug.ReadBuildInfo()
	if !ok {
		return info
	}
	if info.Version == "dev" && bi.Main.Version != "" && bi.Main.Version != "(devel)" {
		info.Version = bi.Main.Version
	}
	for _, s := range bi.Settings {
		switch s.Key {
		case "vcs.revision":
			if info.Commit == "none" && len(s.Value) >= 7 {
				info.Commit = s.Value[:7]
			}
		case "vcs.time":
			if info.Date == "unknown" {
				info.Date = s.Value
			}
		}
	}
	return info
}

// String 返回单行版本描述，用于 cobra 的 --version 输出。
func String() string {
	info := Get()
	return fmt.Sprintf("%s (commit %s, built %s, %s/%s, %s)",
		info.Version, info.Commit, info.Date, info.OS, info.Arch, info.GoVersion)
}
