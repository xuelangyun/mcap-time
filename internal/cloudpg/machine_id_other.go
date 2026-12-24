//go:build !windows

package cloudpg

import (
	"os"
	"strings"
)

// readOSMachineID 在非 Windows 平台读取标准系统 machine-id 文件
func readOSMachineID() string {
	for _, p := range []string{"/etc/machine-id", "/var/lib/dbus/machine-id"} {
		if raw, err := os.ReadFile(p); err == nil {
			if trimmed := strings.TrimSpace(string(raw)); trimmed != "" {
				return trimmed
			}
		}
	}
	return ""
}
