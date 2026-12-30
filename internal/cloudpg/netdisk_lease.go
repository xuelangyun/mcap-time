package cloudpg

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

const (
	// NetdiskIntranetRouteKey 标识网盘内网 Hosts 路由的全局唯一互斥槽位
	NetdiskIntranetRouteKey = "netdisk_intranet"
	// DefaultNetdiskIntranetLeaseTTL 默认内网租约有效期（90s 足以扛住 1G 网卡满载造成的多次 PG 延迟抖动；正常传完/暂停/退出仍立即主动释放）
	DefaultNetdiskIntranetLeaseTTL = 90 * time.Second
)

// NetdiskRouteLeaseResult 描述一次向 PostgreSQL 抢占、续租或查询网盘内网互斥租约的结果
type NetdiskRouteLeaseResult struct {
	PGOnline       bool      // 当前 PostgreSQL 是否在线可用
	Acquired       bool      // 本机是否成功持有内网独占租约
	HolderClientID string    // 当前持有租约的客户端 ID
	HolderHostname string    // 当前持有者的主机名
	HolderLocalIP  string    // 当前持有者的局域网 IP
	ExpiresAt      time.Time // 租约过期时间
	Error          string    // 异常详情（PG 离线或查询失败时非空）
}

// TryAcquireNetdiskIntranetLease 向 PostgreSQL 原子抢占或续租网盘内网 1G 出口槽位。
// 当槽位空闲、已过 expires_at 或当前已由本机持有时，原子更新并返回 Acquired=true；
// 若已被其他活跃客户端占用或 PG 离线/不可用，则快速返回 Acquired=false（离线时 0ms 瞬时返回绝不阻塞开传），由调用方自动分流 2G 公网上传。
func (m *Manager) TryAcquireNetdiskIntranetLease(ctx context.Context, ttl time.Duration) NetdiskRouteLeaseResult {
	if m == nil {
		return NetdiskRouteLeaseResult{
			PGOnline: false,
			Acquired: false,
			Error:    "云端 PostgreSQL 未启用",
		}
	}
	// PG 离线时直接 0ms 快速失败并唤醒后台异步重连，绝不在网盘开传或 UI 切换路径同步等待建连超时
	pool, err := m.currentPool()
	if err != nil || pool == nil {
		m.Wake()
		return NetdiskRouteLeaseResult{
			PGOnline: false,
			Acquired: false,
			Error:    ErrCloudUnavailable.Error(),
		}
	}
	if ttl <= 0 {
		ttl = DefaultNetdiskIntranetLeaseTTL
	}
	qCtx := ctx
	var cancel context.CancelFunc
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		qCtx, cancel = context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
	}

	id := m.Identity()
	ttlSec := int(ttl.Seconds())
	if ttlSec < 15 {
		ttlSec = 15
	}

	var holderID, holderHost, holderIP string
	var expiresAt time.Time

	// 单条 CTE 合并抢占/续租与持有者查询：无论抢占成功还是被他人占用，全程仅需 1 次网络 RTT，显著降低满载带宽下的超时概率
	err = pool.QueryRow(qCtx, `
		WITH attempt AS (
			INSERT INTO mcap_netdisk_route_leases (
				route_key, holder_client_id, holder_hostname, holder_local_ip, acquired_at, renewed_at, expires_at
			) VALUES (
				$1, $2, $3, $4, NOW(), NOW(), NOW() + make_interval(secs => $5)
			)
			ON CONFLICT (route_key) DO UPDATE SET
				holder_client_id = EXCLUDED.holder_client_id,
				holder_hostname  = EXCLUDED.holder_hostname,
				holder_local_ip  = EXCLUDED.holder_local_ip,
				acquired_at      = CASE
					WHEN mcap_netdisk_route_leases.holder_client_id = EXCLUDED.holder_client_id
					THEN mcap_netdisk_route_leases.acquired_at
					ELSE NOW()
				END,
				renewed_at       = NOW(),
				expires_at       = NOW() + make_interval(secs => $5)
			WHERE mcap_netdisk_route_leases.holder_client_id = EXCLUDED.holder_client_id
			   OR mcap_netdisk_route_leases.expires_at <= NOW()
			RETURNING holder_client_id, holder_hostname, holder_local_ip, expires_at
		)
		SELECT holder_client_id, holder_hostname, holder_local_ip, expires_at FROM attempt
		UNION ALL
		SELECT holder_client_id, holder_hostname, holder_local_ip, expires_at
		FROM mcap_netdisk_route_leases
		WHERE route_key = $1 AND NOT EXISTS (SELECT 1 FROM attempt)
		LIMIT 1
	`, NetdiskIntranetRouteKey, id.ClientID, id.Hostname, id.LocalIP, ttlSec).Scan(&holderID, &holderHost, &holderIP, &expiresAt)

	if err == nil {
		m.recordQuerySuccess()
		return NetdiskRouteLeaseResult{
			PGOnline:       true,
			Acquired:       holderID == id.ClientID,
			HolderClientID: holderID,
			HolderHostname: holderHost,
			HolderLocalIP:  holderIP,
			ExpiresAt:      expiresAt,
		}
	}

	if errors.Is(err, pgx.ErrNoRows) {
		m.recordQuerySuccess()
		return NetdiskRouteLeaseResult{PGOnline: true, Acquired: false}
	}

	m.recordQueryFailure(err)
	return NetdiskRouteLeaseResult{
		PGOnline: false,
		Acquired: false,
		Error:    err.Error(),
	}
}

// ReleaseNetdiskIntranetLease 主动释放当前本机持有的网盘内网独占租约（绝不误删其他客户端的租约）
func (m *Manager) ReleaseNetdiskIntranetLease(ctx context.Context) error {
	if m == nil {
		return nil
	}
	pool, err := m.currentPool()
	if err != nil || pool == nil {
		return nil
	}
	qCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	id := m.Identity()
	_, err = pool.Exec(qCtx, `
		DELETE FROM mcap_netdisk_route_leases
		WHERE route_key = $1 AND holder_client_id = $2
	`, NetdiskIntranetRouteKey, id.ClientID)
	return err
}

// QueryNetdiskIntranetLease 只读查询当前 PostgreSQL 中网盘内网 1G 槽位的持有状态（PG 离线时 0ms 快速返回不阻塞）
func (m *Manager) QueryNetdiskIntranetLease(ctx context.Context) NetdiskRouteLeaseResult {
	if m == nil {
		return NetdiskRouteLeaseResult{PGOnline: false, Error: "云端 PostgreSQL 未启用"}
	}
	pool, err := m.currentPool()
	if err != nil || pool == nil {
		return NetdiskRouteLeaseResult{PGOnline: false, Error: ErrCloudUnavailable.Error()}
	}
	qCtx := ctx
	var cancel context.CancelFunc
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		qCtx, cancel = context.WithTimeout(ctx, 4*time.Second)
		defer cancel()
	}

	id := m.Identity()
	var holderID, holderHost, holderIP string
	var expiresAt time.Time
	err = pool.QueryRow(qCtx, `
		SELECT holder_client_id, holder_hostname, holder_local_ip, expires_at
		FROM mcap_netdisk_route_leases
		WHERE route_key = $1 AND expires_at > NOW()
	`, NetdiskIntranetRouteKey).Scan(&holderID, &holderHost, &holderIP, &expiresAt)
	if errors.Is(err, pgx.ErrNoRows) {
		m.recordQuerySuccess()
		return NetdiskRouteLeaseResult{PGOnline: true, Acquired: false}
	}
	if err != nil {
		m.recordQueryFailure(err)
		return NetdiskRouteLeaseResult{PGOnline: false, Error: err.Error()}
	}
	m.recordQuerySuccess()
	return NetdiskRouteLeaseResult{
		PGOnline:       true,
		Acquired:       holderID == id.ClientID,
		HolderClientID: holderID,
		HolderHostname: holderHost,
		HolderLocalIP:  holderIP,
		ExpiresAt:      expiresAt,
	}
}
