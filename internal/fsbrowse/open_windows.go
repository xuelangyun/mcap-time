//go:build windows

package fsbrowse

import (
	"fmt"
	"os/exec"
)

// openDirectoryOS 调用 Windows 资源管理器打开指定目录
func openDirectoryOS(cleanPath string) error {
	cmd := exec.Command("explorer.exe", cleanPath)
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("拉起资源管理器失败: %w", err)
	}
	return nil
}
