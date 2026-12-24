//go:build windows

package cloudpg

import (
	"strings"

	"golang.org/x/sys/windows/registry"
)

// readOSMachineID 在 Windows 上零子进程直接读取注册表 MachineGuid
func readOSMachineID() string {
	key, err := registry.OpenKey(registry.LOCAL_MACHINE, `SOFTWARE\Microsoft\Cryptography`, registry.QUERY_VALUE)
	if err != nil {
		return ""
	}
	defer key.Close()
	val, _, err := key.GetStringValue("MachineGuid")
	if err != nil {
		return ""
	}
	return strings.TrimSpace(val)
}
