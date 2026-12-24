package cloudpg

import (
	"crypto/sha256"
	"encoding/hex"
	"net"
	"os"
	"runtime"
	"sort"
	"strings"
	"time"
)

// ClientNodeIdentity 描述当前运行节点的自动采集身份信息（不含任何手工备注）
type ClientNodeIdentity struct {
	ClientID   string // 基于操作系统机器指纹 SHA-256 生成的稳定节点 ID
	Hostname   string // 操作系统主机名
	LocalIP    string // 局域网 IPv4 地址
	OSName     string // 操作系统类型（windows/linux/darwin）
	AppVersion string // 当前客户端版本号
}

// ResolveClientIdentity 自动采集当前机器的稳定节点标识、主机名与局域网 IP
func ResolveClientIdentity(appVersion, dsn string) ClientNodeIdentity {
	hostname, _ := os.Hostname()
	hostname = strings.TrimSpace(hostname)
	if hostname == "" {
		hostname = "unknown-host"
	}

	rawSeed := strings.TrimSpace(readOSMachineID())
	if rawSeed == "" {
		rawSeed = fallbackMachineSeed(hostname)
	}
	sum := sha256.Sum256([]byte("mcap-time-client-v1|" + runtime.GOOS + "|" + rawSeed))
	clientID := "node_" + hex.EncodeToString(sum[:8])

	return ClientNodeIdentity{
		ClientID:   clientID,
		Hostname:   hostname,
		LocalIP:    detectLocalIPv4(TargetDialAddr(dsn)),
		OSName:     runtime.GOOS,
		AppVersion: strings.TrimSpace(appVersion),
	}
}

// fallbackMachineSeed 在无法读取操作系统机器 GUID 时回退为主机名与非回环网卡 MAC 组合
func fallbackMachineSeed(hostname string) string {
	var macs []string
	if ifaces, err := net.Interfaces(); err == nil {
		for _, iface := range ifaces {
			if iface.Flags&net.FlagLoopback != 0 || len(iface.HardwareAddr) == 0 {
				continue
			}
			macs = append(macs, strings.ToLower(iface.HardwareAddr.String()))
		}
	}
	sort.Strings(macs)
	return hostname + "|" + strings.Join(macs, ",")
}

// detectLocalIPv4 优先通过无发包 UDP 路由探测获取面向目标 PG 的本机出口 IPv4，失败时回退首个私有 IPv4
func detectLocalIPv4(targetAddr string) string {
	if targetAddr == "" {
		targetAddr = DefaultPGHost + ":5432"
	}
	if conn, err := net.DialTimeout("udp", targetAddr, time.Second); err == nil {
		defer conn.Close()
		if udpAddr, ok := conn.LocalAddr().(*net.UDPAddr); ok && udpAddr.IP != nil {
			if v4 := udpAddr.IP.To4(); v4 != nil && !v4.IsLoopback() {
				return v4.String()
			}
		}
	}

	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return ""
	}
	var fallback string
	for _, addr := range addrs {
		ipNet, ok := addr.(*net.IPNet)
		if !ok || ipNet.IP == nil || ipNet.IP.IsLoopback() {
			continue
		}
		v4 := ipNet.IP.To4()
		if v4 == nil {
			continue
		}
		if v4.IsPrivate() {
			return v4.String()
		}
		if fallback == "" {
			fallback = v4.String()
		}
	}
	return fallback
}
