//go:build windows

package uploader

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"
	"unsafe"
)

var errDiskAlreadyOffline = errors.New("disk already offline")

const (
	winDriveUnknown     = 0
	winDriveNoRootDir   = 1
	winDriveRemovable   = 2
	winDriveFixed       = 3
	winDriveRemote      = 4
	winDriveCDROM       = 5
	winDriveRAMDisk     = 6

	winFileShareRead   = 0x00000001
	winFileShareWrite  = 0x00000002
	winGenericRead     = 0x80000000
	winGenericWrite    = 0x40000000
	winOpenExisting    = 3

	fsctlLockVolume          = 0x00090018
	fsctlDismountVolume      = 0x00090020
	ioctlStorageMediaRemoval = 0x002D4804
	ioctlStorageEjectMedia   = 0x002D4808
	ioctlStorageGetDevNumber = 0x002D1080

	digcfPresent         = 0x00000002
	digcfDeviceInterface = 0x00000010

	crSuccess = 0x00000000

	errFileNotFound    = syscall.Errno(2)
	errPathNotFound    = syscall.Errno(3)
	errNotReady        = syscall.Errno(21)
	errNoMoreItems     = syscall.Errno(259)
	errInvalidFunction = syscall.Errno(1)
)

type winGUID struct {
	Data1 uint32
	Data2 uint16
	Data3 uint16
	Data4 [8]byte
}

// GUID_DEVINTERFACE_DISK = {53F56307-B6BF-11D0-94F2-00A0C91EFB8B}
var guidDevInterfaceDisk = winGUID{
	Data1: 0x53f56307,
	Data2: 0xb6bf,
	Data3: 0x11d0,
	Data4: [8]byte{0x94, 0xf2, 0x00, 0xa0, 0xc9, 0x1e, 0xfb, 0x8b},
}

type storageDeviceNumber struct {
	DeviceType      uint32
	DeviceNumber    uint32
	PartitionNumber uint32
}

type preventMediaRemoval struct {
	PreventMediaRemoval byte
}

type spDevInfoData struct {
	CbSize    uint32
	ClassGuid winGUID
	DevInst   uint32
	Reserved  uintptr
}

type spDeviceInterfaceData struct {
	CbSize             uint32
	InterfaceClassGuid winGUID
	Flags              uint32
	Reserved           uintptr
}

var (
	modKernel32 = syscall.NewLazyDLL("kernel32.dll")
	modSetupAPI = syscall.NewLazyDLL("setupapi.dll")
	modCfgMgr32 = syscall.NewLazyDLL("cfgmgr32.dll")

	procGetDriveTypeW                   = modKernel32.NewProc("GetDriveTypeW")
	procSetupDiGetClassDevsW            = modSetupAPI.NewProc("SetupDiGetClassDevsW")
	procSetupDiEnumDeviceInterfaces     = modSetupAPI.NewProc("SetupDiEnumDeviceInterfaces")
	procSetupDiGetDeviceInterfaceDetail = modSetupAPI.NewProc("SetupDiGetDeviceInterfaceDetailW")
	procSetupDiDestroyDeviceInfoList    = modSetupAPI.NewProc("SetupDiDestroyDeviceInfoList")
	procCMGetParent                     = modCfgMgr32.NewProc("CM_Get_Parent")
	procCMRequestDeviceEjectW           = modCfgMgr32.NewProc("CM_Request_Device_EjectW")
)

func extractWindowsDriveVolume(dirPath string) string {
	clean := filepath.Clean(strings.TrimSpace(dirPath))
	if abs, err := filepath.Abs(clean); err == nil {
		clean = abs
	}
	vol := strings.TrimSpace(filepath.VolumeName(clean))
	if len(vol) == 2 && vol[1] == ':' {
		return strings.ToUpper(vol)
	}
	return ""
}

func isProtectedWindowsVolume(vol, stateDir string) (bool, string) {
	volUpper := strings.ToUpper(strings.TrimSpace(vol))
	if volUpper == "" {
		return true, "无法识别该目录所属的本地磁盘盘符"
	}
	sysDrive := strings.ToUpper(strings.TrimSpace(os.Getenv("SystemDrive")))
	if sysDrive == "" {
		sysDrive = "C:"
	}
	if volUpper == sysDrive {
		return true, fmt.Sprintf("系统盘 %s 禁止安全弹出", volUpper)
	}
	if exePath, err := os.Executable(); err == nil {
		if exeVol := extractWindowsDriveVolume(exePath); exeVol != "" && exeVol == volUpper {
			return true, fmt.Sprintf("磁盘 %s 正在运行当前程序，无法安全弹出", volUpper)
		}
	}
	if stateDir != "" {
		if stateVol := extractWindowsDriveVolume(stateDir); stateVol != "" && stateVol == volUpper {
			return true, fmt.Sprintf("磁盘 %s 存放当前程序数据库，无法安全弹出", volUpper)
		}
	}
	return false, ""
}

// ejectDiskForPath 在 Windows 下对指定目录所在外接磁盘执行系统级安全弹出/卸载。
// 返回展示盘符标签；若磁盘已离线则返回 errDiskAlreadyOffline。
func ejectDiskForPath(ctx context.Context, rootPath, stateDir string) (string, error) {
	vol := extractWindowsDriveVolume(rootPath)
	if vol == "" {
		return "", fmt.Errorf("目录 %s 不属于本地盘符（如网络共享路径），不支持安全卸载磁盘", rootPath)
	}
	if protected, reason := isProtectedWindowsVolume(vol, stateDir); protected {
		return vol, errors.New(reason)
	}

	rootSlash := vol + `\`
	rootPtr, err := syscall.UTF16PtrFromString(rootSlash)
	if err != nil {
		return vol, fmt.Errorf("解析盘符 %s 失败: %w", vol, err)
	}
	driveType, _, _ := procGetDriveTypeW.Call(uintptr(unsafe.Pointer(rootPtr)))
	if driveType == winDriveNoRootDir || driveType == winDriveUnknown {
		return vol, errDiskAlreadyOffline
	}
	if driveType == winDriveRemote {
		return vol, fmt.Errorf("磁盘 %s 为网络映射驱动器，不支持物理弹出", vol)
	}

	devPath := `\\.\` + vol
	devPtr, err := syscall.UTF16PtrFromString(devPath)
	if err != nil {
		return vol, fmt.Errorf("构造卷设备路径失败: %w", err)
	}
	hVol, err := syscall.CreateFile(
		devPtr,
		winGenericRead|winGenericWrite,
		winFileShareRead|winFileShareWrite,
		nil,
		winOpenExisting,
		0,
		0,
	)
	if err != nil {
		// 尝试只读打开以获取设备号并走 PnP 弹出
		if errors.Is(err, errFileNotFound) || errors.Is(err, errPathNotFound) {
			return vol, errDiskAlreadyOffline
		}
		hVol, err = syscall.CreateFile(
			devPtr,
			winGenericRead,
			winFileShareRead|winFileShareWrite,
			nil,
			winOpenExisting,
			0,
			0,
		)
		if err != nil {
			if errors.Is(err, errFileNotFound) || errors.Is(err, errPathNotFound) {
				return vol, errDiskAlreadyOffline
			}
			return vol, fmt.Errorf("无法打开磁盘 %s 卷句柄（可能权限不足或已被占用）: %w", vol, err)
		}
	}

	var devNum storageDeviceNumber
	var bytesReturned uint32
	hasDevNum := syscall.DeviceIoControl(
		hVol,
		ioctlStorageGetDevNumber,
		nil, 0,
		(*byte)(unsafe.Pointer(&devNum)), uint32(unsafe.Sizeof(devNum)),
		&bytesReturned, nil,
	) == nil

	// 1) 尝试锁定并卸载卷（短暂重试，等待刚结束的文件句柄完全释放）
	var lockErr error
	for attempt := 0; attempt < 5; attempt++ {
		if ctx != nil && ctx.Err() != nil {
			_ = syscall.CloseHandle(hVol)
			return vol, ctx.Err()
		}
		lockErr = syscall.DeviceIoControl(hVol, fsctlLockVolume, nil, 0, nil, 0, &bytesReturned, nil)
		if lockErr == nil {
			break
		}
		time.Sleep(120 * time.Millisecond)
	}

	dismounted := false
	ejectedByIOCTL := false
	if lockErr == nil {
		if err := syscall.DeviceIoControl(hVol, fsctlDismountVolume, nil, 0, nil, 0, &bytesReturned, nil); err == nil {
			dismounted = true
			pmr := preventMediaRemoval{PreventMediaRemoval: 0}
			_ = syscall.DeviceIoControl(
				hVol,
				ioctlStorageMediaRemoval,
				(*byte)(unsafe.Pointer(&pmr)), uint32(unsafe.Sizeof(pmr)),
				nil, 0,
				&bytesReturned, nil,
			)
			if driveType == winDriveRemovable || driveType == winDriveCDROM {
				if err := syscall.DeviceIoControl(hVol, ioctlStorageEjectMedia, nil, 0, nil, 0, &bytesReturned, nil); err == nil {
					ejectedByIOCTL = true
				}
			}
		}
	}
	// 先关闭卷句柄，再执行 PnP 安全删除硬件请求，防止自身句柄阻塞 CM_Request_Device_EjectW
	_ = syscall.CloseHandle(hVol)

	// 2) 通过 SetupAPI + CfgMgr32 请求系统安全弹出 USB/外接磁盘设备（等价于系统托盘“安全删除硬件”）
	var pnpErr error
	if hasDevNum {
		if err := requestPnPDiskEject(devNum.DeviceNumber, vol); err == nil {
			return vol, nil
		} else {
			pnpErr = err
		}
	}

	// 若为可移动介质且已通过 IOCTL 弹出成功，视为成功
	if ejectedByIOCTL {
		return vol, nil
	}
	if dismounted && driveType == winDriveRemovable {
		return vol, nil
	}
	if pnpErr != nil {
		return vol, pnpErr
	}
	if lockErr != nil {
		return vol, fmt.Errorf("磁盘 %s 正被其他程序占用，无法安全卸载，请先关闭访问该盘的窗口后重试", vol)
	}
	return vol, fmt.Errorf("磁盘 %s 不支持安全弹出（可能为内置固定磁盘，若仅需从列表移除请点击 ×）", vol)
}

func requestPnPDiskEject(targetDevNum uint32, vol string) error {
	hDevInfo, _, callErr := procSetupDiGetClassDevsW.Call(
		uintptr(unsafe.Pointer(&guidDevInterfaceDisk)),
		0,
		0,
		uintptr(digcfPresent|digcfDeviceInterface),
	)
	if hDevInfo == 0 || hDevInfo == ^uintptr(0) {
		return fmt.Errorf("枚举磁盘设备失败: %v", callErr)
	}
	defer procSetupDiDestroyDeviceInfoList.Call(hDevInfo)

	var foundDevInst uint32
	for idx := uint32(0); ; idx++ {
		var ifaceData spDeviceInterfaceData
		ifaceData.CbSize = uint32(unsafe.Sizeof(ifaceData))
		ok, _, err := procSetupDiEnumDeviceInterfaces.Call(
			hDevInfo,
			0,
			uintptr(unsafe.Pointer(&guidDevInterfaceDisk)),
			uintptr(idx),
			uintptr(unsafe.Pointer(&ifaceData)),
		)
		if ok == 0 {
			if errors.Is(err, errNoMoreItems) {
				break
			}
			break
		}

		var requiredSize uint32
		procSetupDiGetDeviceInterfaceDetail.Call(
			hDevInfo,
			uintptr(unsafe.Pointer(&ifaceData)),
			0,
			0,
			uintptr(unsafe.Pointer(&requiredSize)),
			0,
		)
		if requiredSize <= 4 {
			continue
		}

		buf := make([]byte, requiredSize)
		// SP_DEVICE_INTERFACE_DETAIL_DATA_W.cbSize: 64 位为 8，32 位为 6
		if unsafe.Sizeof(uintptr(0)) == 8 {
			*(*uint32)(unsafe.Pointer(&buf[0])) = 8
		} else {
			*(*uint32)(unsafe.Pointer(&buf[0])) = 6
		}
		var devInfo spDevInfoData
		devInfo.CbSize = uint32(unsafe.Sizeof(devInfo))

		ok2, _, _ := procSetupDiGetDeviceInterfaceDetail.Call(
			hDevInfo,
			uintptr(unsafe.Pointer(&ifaceData)),
			uintptr(unsafe.Pointer(&buf[0])),
			uintptr(requiredSize),
			0,
			uintptr(unsafe.Pointer(&devInfo)),
		)
		if ok2 == 0 {
			continue
		}

		// DevicePath 从 buf[4] 开始（UTF-16 字符串）
		pathU16 := (*uint16)(unsafe.Pointer(&buf[4]))
		hDisk, err := syscall.CreateFile(
			pathU16,
			0,
			winFileShareRead|winFileShareWrite,
			nil,
			winOpenExisting,
			0,
			0,
		)
		if err != nil {
			continue
		}
		var dn storageDeviceNumber
		var ret uint32
		err = syscall.DeviceIoControl(
			hDisk,
			ioctlStorageGetDevNumber,
			nil, 0,
			(*byte)(unsafe.Pointer(&dn)), uint32(unsafe.Sizeof(dn)),
			&ret, nil,
		)
		_ = syscall.CloseHandle(hDisk)
		if err == nil && dn.DeviceNumber == targetDevNum {
			foundDevInst = devInfo.DevInst
			break
		}
	}

	if foundDevInst == 0 {
		return fmt.Errorf("未找到磁盘 %s 对应的物理设备节点", vol)
	}

	// 沿父设备树尝试安全弹出（通常是磁盘 -> USB 存储父设备）
	curInst := foundDevInst
	var lastVetoType uint32
	var lastVetoName string
	for level := 0; level < 3; level++ {
		var parentInst uint32
		cr, _, _ := procCMGetParent.Call(
			uintptr(unsafe.Pointer(&parentInst)),
			uintptr(curInst),
			0,
		)
		if cr != crSuccess || parentInst == 0 {
			break
		}
		curInst = parentInst

		for retry := 0; retry < 3; retry++ {
			var vetoType uint32
			vetoBuf := make([]uint16, 260)
			ejectCR, _, _ := procCMRequestDeviceEjectW.Call(
				uintptr(curInst),
				uintptr(unsafe.Pointer(&vetoType)),
				uintptr(unsafe.Pointer(&vetoBuf[0])),
				uintptr(len(vetoBuf)),
				0,
			)
			if ejectCR == crSuccess && vetoType == 0 {
				return nil
			}
			lastVetoType = vetoType
			lastVetoName = strings.TrimSpace(syscall.UTF16ToString(vetoBuf))
			if vetoType == 0 {
				break
			}
			time.Sleep(150 * time.Millisecond)
		}
	}

	if lastVetoType != 0 {
		// PNP_VetoIllegalDeviceRequest = 4（常见于内置不可移除固定硬盘）
		if lastVetoType == 4 {
			return fmt.Errorf("磁盘 %s 为本地固定磁盘，不支持系统级安全弹出（若仅需从列表移除请点击 ×）", vol)
		}
		if lastVetoName != "" {
			return fmt.Errorf("磁盘 %s 正被占用（%s），请关闭相关程序后重试", vol, lastVetoName)
		}
		return fmt.Errorf("磁盘 %s 正被其他程序占用，无法安全弹出，请关闭访问该盘的窗口后重试", vol)
	}
	return fmt.Errorf("磁盘 %s 暂不支持系统级安全弹出", vol)
}
