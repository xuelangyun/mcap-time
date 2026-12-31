package netdisk

import (
	"context"
	"fmt"
	"strings"
	"time"
)

const (
	intranetLeaseTTL               = 90 * time.Second
	intranetLeaseRenewInterval     = 15 * time.Second
	intranetLeaseFastRetryInterval = 5 * time.Second
	intranetLeaseGraceMargin       = 12 * time.Second
	intranetLeaseFrontTimeout      = 1800 * time.Millisecond
	intranetLeaseBgTimeout         = 6 * time.Second
)

// IntranetLeaseResult 描述底层分布式锁（PostgreSQL）返回的一次抢占/查询结果
type IntranetLeaseResult struct {
	PGOnline       bool
	Acquired       bool
	HolderClientID string
	HolderHostname string
	HolderLocalIP  string
	ExpiresAt      time.Time
	Error          string
}

// IntranetLeaseCoordinator 抽象基于 PostgreSQL 的网盘内网线路互斥租约接口（便于解耦与单测）
type IntranetLeaseCoordinator interface {
	TryAcquireIntranetLease(ctx context.Context, ttl time.Duration) IntranetLeaseResult
	ReleaseIntranetLease(ctx context.Context) error
	QueryIntranetLease(ctx context.Context) IntranetLeaseResult
}

// disabledLeaseCoordinator 在用户关闭 PostgreSQL 时使用，强制拒绝内网独占以防多机冲突，自动回落公网
type disabledLeaseCoordinator struct{}

func (disabledLeaseCoordinator) TryAcquireIntranetLease(_ context.Context, _ time.Duration) IntranetLeaseResult {
	return IntranetLeaseResult{
		PGOnline: false,
		Acquired: false,
		Error:    "PostgreSQL 已关闭，无法确认内网独占状态",
	}
}

func (disabledLeaseCoordinator) ReleaseIntranetLease(_ context.Context) error { return nil }

func (disabledLeaseCoordinator) QueryIntranetLease(_ context.Context) IntranetLeaseResult {
	return IntranetLeaseResult{
		PGOnline: false,
		Acquired: false,
		Error:    "PostgreSQL 已关闭",
	}
}

// DisabledIntranetLeaseCoordinator 返回 PG 未启用时的安全回落协调器（始终回落公网上传）
func DisabledIntranetLeaseCoordinator() IntranetLeaseCoordinator {
	return disabledLeaseCoordinator{}
}

// SetIntranetLeaseCoordinator 注入 PostgreSQL 内网互斥租约协调器，并启动后台续租/自动回切协程
func (m *Manager) SetIntranetLeaseCoordinator(coord IntranetLeaseCoordinator) {
	if m == nil {
		return
	}
	m.leaseMu.Lock()
	m.leaseCoord = coord
	m.leaseStatus = IntranetLeaseStatus{Enabled: coord != nil}
	startLoop := coord != nil && !m.leaseLoopStarted
	if startLoop {
		m.leaseLoopStarted = true
	}
	m.leaseMu.Unlock()

	if coord != nil {
		syncCtx, cancel := context.WithTimeout(m.ctx, 4*time.Second)
		_, _ = m.ApplyUploadRouteToDaemon(syncCtx)
		cancel()
		m.hub.TriggerRefresh()
	}

	if startLoop {
		go m.intranetLeaseLoop()
	}
}

// isActivelyUploadingNetdisk 判断当前本机是否正在执行网盘上传（用于决定是否需要占用内网独占租约）
func (m *Manager) isActivelyUploadingNetdisk() bool {
	if m == nil {
		return false
	}
	if m.hub != nil {
		snap := m.hub.GetSnapshot()
		if snap.DaemonReachable && snap.DaemonInit {
			if snap.Summary.TransferringCount > 0 || snap.Summary.TotalUploadSpeed > 0 {
				return true
			}
			if snap.UploadRunning.TransferDetail.RemainFiles > 0 || len(snap.UploadRunning.TaskList) > 0 {
				return true
			}
		}
	}
	m.assignedMu.RLock()
	for _, it := range m.assigned {
		if it.Status == "uploading" && it.TransferStage != "paused" {
			m.assignedMu.RUnlock()
			return true
		}
	}
	m.assignedMu.RUnlock()
	return false
}

func wantsIntranetSlot(configuredMode string) bool {
	m := strings.ToLower(strings.TrimSpace(configuredMode))
	return m == "" || m == "auto"
}

func (m *Manager) intranetLeaseLoop() {
	timer := time.NewTimer(intranetLeaseRenewInterval)
	defer timer.Stop()

	for {
		select {
		case <-m.ctx.Done():
			return
		case <-timer.C:
			cfg := m.store.GetNetdiskConfig()
			m.leaseMu.RLock()
			coord := m.leaseCoord
			wasHeld := m.leaseStatus.HeldBySelf
			prevMode := m.effectiveRoute
			prevPGOnline := m.leaseStatus.PGOnline
			m.leaseMu.RUnlock()

			nextInterval := intranetLeaseRenewInterval
			if coord != nil {
				uploading := m.isActivelyUploadingNetdisk()
				// 仅当处于 auto 自动分流且正在上传，或本机此前持有租约（空闲/切手动模式需释放）时才同步 PG 租约
				if wasHeld || (wantsIntranetSlot(cfg.UploadRouteMode) && uploading) {
					tickCtx, cancel := context.WithTimeout(m.ctx, intranetLeaseBgTimeout)
					_, _ = m.applyUploadRouteWithOptions(tickCtx, false, false)
					cancel()

					m.leaseMu.RLock()
					curMode := m.effectiveRoute
					nowHeld := m.leaseStatus.HeldBySelf
					nowPGOnline := m.leaseStatus.PGOnline
					m.leaseMu.RUnlock()
					if curMode != prevMode || nowHeld != wasHeld || nowPGOnline != prevPGOnline {
						m.hub.TriggerRefresh()
					}
					// 若当前仍在宽限期内保持 1G 内网但 PG 响应慢/超时，5s 后加快重试续租，确保在 TTL 到期前无缝续上
					if nowHeld && !nowPGOnline {
						nextInterval = intranetLeaseFastRetryInterval
					}
				}
			}
			timer.Reset(nextInterval)
		}
	}
}

// resolveEffectiveUploadRoute 根据用户配置、当前是否正在上传网盘以及 PostgreSQL 内网 1G 槽位，决定实际生效的路由模式（public | hosts）。
// 设计目标：内网出口 1G、公网出口 2G，通过 PG 确保同一时间仅 1 台处于 auto 模式的上传机器走 1G 内网，其余上传机器走 2G 公网，合计跑满 3G 总带宽。
// 路由仲裁规则：
// 1. 用户手动选择 public：强制固定走 2G 公网，若此前持有内网槽位则立即释放；
// 2. 用户手动选择 hosts：强制固定走 1G 内网 Hosts（不受上传状态、PG 离线或他机占槽限制），若此前因 auto 持有槽位则顺带释放；
// 3. 用户选择 auto 且未启用 PG 协调器：兼容单机/无 PG 单测模式，直接生效 hosts；
// 4. 用户选择 auto 且启用 PG 协调器：
//    - 仅当「正在上传网盘」或 forceAcquire=true（即将开传）时向 PG 抢占/续租唯一的 1G 内网槽位；
//    - 抢到槽位则走 1G 内网（hosts）；已被另一台正在上传的机器占满，则自动分流走 2G 公网（public）；
//    - 若本机已持有有效租约，且在 1G 网口打满时偶发 PG 续租超时（!PGOnline），只要本地租约距过期仍留有 >= 12s 安全余量，
//      则继续保持 1G 内网不抖动、不回切公网，并加快后台续租重试；仅宽限期真正耗尽才安全切回 2G 公网；
//    - 当前未在上传网盘（空闲/已暂停/已传完）：不占用 1G 内网槽位，若此前持有则立即释放供其他正在上传的机器利用。
func (m *Manager) resolveEffectiveUploadRoute(ctx context.Context, configuredMode string, forceAcquire bool) (effectiveMode string, status IntranetLeaseStatus) {
	normMode := normalizeUploadRouteMode(configuredMode)

	m.leaseMu.RLock()
	coord := m.leaseCoord
	prevStatus := m.leaseStatus
	wasHeld := prevStatus.HeldBySelf
	m.leaseMu.RUnlock()

	if normMode == "public" {
		if coord != nil && wasHeld {
			relCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			_ = coord.ReleaseIntranetLease(relCtx)
			cancel()
		}
		st := IntranetLeaseStatus{
			Enabled:    coord != nil,
			PGOnline:   coord != nil && prevStatus.PGOnline,
			HeldBySelf: false,
			Message:    "手动固定 2G 公网出口（绕过系统 hosts）",
		}
		m.leaseMu.Lock()
		m.leaseStatus = st
		m.effectiveRoute = "public"
		m.leaseMu.Unlock()
		return "public", st
	}

	if normMode == "hosts" {
		if coord != nil && wasHeld {
			relCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			_ = coord.ReleaseIntranetLease(relCtx)
			cancel()
		}
		st := IntranetLeaseStatus{
			Enabled:    coord != nil,
			PGOnline:   coord != nil && prevStatus.PGOnline,
			HeldBySelf: false,
			Message:    "手动固定 1G 内网 Hosts 出口（不受自动分流与 PG 租约限制）",
		}
		m.leaseMu.Lock()
		m.leaseStatus = st
		m.effectiveRoute = "hosts"
		m.leaseMu.Unlock()
		return "hosts", st
	}

	if coord == nil {
		st := IntranetLeaseStatus{Enabled: false, HeldBySelf: true}
		m.leaseMu.Lock()
		m.leaseStatus = st
		m.effectiveRoute = "hosts"
		m.leaseMu.Unlock()
		return "hosts", st
	}

	uploading := forceAcquire || m.isActivelyUploadingNetdisk()
	if !uploading {
		if wasHeld {
			relCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			_ = coord.ReleaseIntranetLease(relCtx)
			cancel()
		}
		qRes := coord.QueryIntranetLease(ctx)
		st := IntranetLeaseStatus{
			Enabled:        true,
			PGOnline:       qRes.PGOnline,
			HeldBySelf:     false,
			HolderClientID: qRes.HolderClientID,
			HolderHostname: qRes.HolderHostname,
			HolderLocalIP:  qRes.HolderLocalIP,
		}
		if !qRes.ExpiresAt.IsZero() {
			st.ExpiresAtUnix = qRes.ExpiresAt.Unix()
		}
		if !qRes.PGOnline {
			st.Message = "自动分流待命（PG 不可用，开传将走 2G 公网）"
		} else if qRes.HolderClientID != "" {
			holder := formatLeaseHolder(qRes.HolderHostname, qRes.HolderLocalIP, qRes.HolderClientID)
			st.Message = fmt.Sprintf("自动分流待命（1G 内网正由 %s 上传跑满，本机开传将分流 2G 公网）", holder)
		} else {
			st.Message = "自动分流待命（1G 内网空闲，开传自动占用；其余机器分流 2G 公网）"
		}
		m.leaseMu.Lock()
		m.leaseStatus = st
		m.effectiveRoute = "public"
		m.leaseMu.Unlock()
		return "public", st
	}

	res := coord.TryAcquireIntranetLease(ctx, intranetLeaseTTL)
	st := IntranetLeaseStatus{
		Enabled:        true,
		PGOnline:       res.PGOnline,
		HeldBySelf:     res.Acquired,
		HolderClientID: res.HolderClientID,
		HolderHostname: res.HolderHostname,
		HolderLocalIP:  res.HolderLocalIP,
	}
	if !res.ExpiresAt.IsZero() {
		st.ExpiresAtUnix = res.ExpiresAt.Unix()
	}

	if res.Acquired {
		st.Message = "上传中 · 本机已占用 1G 内网出口（其余机器自动分流 2G 公网）"
		m.leaseMu.Lock()
		m.leaseStatus = st
		m.effectiveRoute = "hosts"
		m.leaseMu.Unlock()
		return "hosts", st
	}

	// 抗带宽拥塞抖动宽限：若本机此前已持有有效 1G 内网租约且未进入过期安全边界，
	// 当 PG 因 1G 网卡打满暂时慢/超时（!PGOnline）时，继续保持 1G 内网不抖动，绝不平白回切公网浪费租约。
	if !res.PGOnline && wasHeld && prevStatus.ExpiresAtUnix > 0 {
		remainSec := prevStatus.ExpiresAtUnix - time.Now().Unix()
		if remainSec > int64(intranetLeaseGraceMargin.Seconds()) {
			retained := prevStatus
			retained.Enabled = true
			retained.PGOnline = false
			retained.HeldBySelf = true
			retained.FallbackPublic = false
			retained.Message = fmt.Sprintf("带宽满载导致 PG 响应较慢，租约有效期内保持 1G 内网（剩余约 %ds，后台自动续租）", remainSec)
			m.leaseMu.Lock()
			m.leaseStatus = retained
			m.effectiveRoute = "hosts"
			m.leaseMu.Unlock()
			return "hosts", retained
		}
	}

	// 1G 内网已由另一台正在上传的机器跑满，或 PG 不可用且无有效本地租约 -> 自动分流至 2G 公网上传
	st.FallbackPublic = true
	if !res.PGOnline {
		st.Message = "PostgreSQL 不可用或响应超时，本机已自动走 2G 公网上传"
	} else {
		holder := formatLeaseHolder(res.HolderHostname, res.HolderLocalIP, res.HolderClientID)
		st.Message = fmt.Sprintf("1G 内网正由 %s 上传占用，本机已自动分流至 2G 公网上传", holder)
	}
	m.leaseMu.Lock()
	m.leaseStatus = st
	m.effectiveRoute = "public"
	m.leaseMu.Unlock()
	return "public", st
}

// releaseIntranetLeaseOnExit 在安全退出或关闭管理器时立即释放本机持有的内网租约
func (m *Manager) releaseIntranetLeaseOnExit(ctx context.Context) {
	if m == nil {
		return
	}
	m.leaseMu.Lock()
	coord := m.leaseCoord
	wasHeld := m.leaseStatus.HeldBySelf
	m.leaseStatus.HeldBySelf = false
	m.leaseMu.Unlock()

	if coord != nil && wasHeld {
		relCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		_ = coord.ReleaseIntranetLease(relCtx)
		cancel()
	}
}

// IntranetLeaseSnapshot 返回当前内网租约状态的线程安全副本
func (m *Manager) IntranetLeaseSnapshot() (effectiveMode string, status IntranetLeaseStatus) {
	if m == nil {
		return "public", IntranetLeaseStatus{}
	}
	m.leaseMu.RLock()
	defer m.leaseMu.RUnlock()
	eff := m.effectiveRoute
	if eff == "" {
		eff = m.store.GetNetdiskConfig().UploadRouteMode
	}
	return eff, m.leaseStatus
}

func formatLeaseHolder(hostname, localIP, clientID string) string {
	h := strings.TrimSpace(hostname)
	ip := strings.TrimSpace(localIP)
	switch {
	case h != "" && ip != "":
		return fmt.Sprintf("%s (%s)", h, ip)
	case h != "":
		return h
	case ip != "":
		return ip
	case strings.TrimSpace(clientID) != "":
		return strings.TrimSpace(clientID)
	default:
		return "其他客户端"
	}
}
