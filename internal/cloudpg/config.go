package cloudpg

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	// DefaultPGHost 默认云端 PostgreSQL 主机地址
	DefaultPGHost = "10.20.100.10"
	// DefaultPGPort 默认云端 PostgreSQL 端口
	DefaultPGPort = 5432
	// DefaultPGDatabase 默认云端 PostgreSQL 数据库名
	DefaultPGDatabase = "prt_galbot_task"
	// DefaultPGUser 默认云端 PostgreSQL 登录账号
	DefaultPGUser = "prt_galbot_task"
	// DefaultPGPassword 默认云端 PostgreSQL 登录密码
	DefaultPGPassword = "prt_galbot_task"

	// DefaultConnectTimeout 建立云端 PG 连接的超时上限（兼顾满载带宽抖动与断网快速失败）
	DefaultConnectTimeout = 6 * time.Second
	// DefaultQueryTimeout 单次云端 PG 同步或查询语句超时上限（容忍 1G 网卡满载排队延迟）
	DefaultQueryTimeout = 12 * time.Second
	// DefaultMaxConns 云端 PG 连接池最大连接数（为心跳/同步、查询、网盘租约各留独立通道，避免互相排队）
	DefaultMaxConns = 3
)

// DefaultDSN 返回内置开箱即用的云端 PostgreSQL 连接串
func DefaultDSN() string {
	return fmt.Sprintf(
		"postgres://%s:%s@%s:%d/%s?sslmode=disable",
		url.QueryEscape(DefaultPGUser),
		url.QueryEscape(DefaultPGPassword),
		DefaultPGHost,
		DefaultPGPort,
		DefaultPGDatabase,
	)
}

// IsDisabledDSN 判断传入的 DSN 配置是否为显式关闭标记（off / disabled / none / false / 0，不区分大小写）
func IsDisabledDSN(raw string) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "off", "disabled", "none", "false", "0":
		return true
	default:
		return false
	}
}

// ResolveDSN 按优先级解析 PostgreSQL 连接串：CLI 参数 > 环境变量 MCAP_PG_DSN > 内置默认配置；
// 当显式设置为 off / disabled（或 none / false / 0）时返回空字符串，表示彻底关闭云端 PG 同步。
func ResolveDSN(cliFlag string) string {
	if trimmed := strings.TrimSpace(cliFlag); trimmed != "" {
		if IsDisabledDSN(trimmed) {
			return ""
		}
		return trimmed
	}
	if env := strings.TrimSpace(os.Getenv("MCAP_PG_DSN")); env != "" {
		if IsDisabledDSN(env) {
			return ""
		}
		return env
	}
	return DefaultDSN()
}

// DatabaseLabel 提取脱敏后的云端库地址标签（不含账号密码），用于状态接口与前端展示
func DatabaseLabel(dsn string) string {
	trimmed := strings.TrimSpace(dsn)
	if trimmed == "" {
		return fmt.Sprintf("%s:%d/%s", DefaultPGHost, DefaultPGPort, DefaultPGDatabase)
	}
	if u, err := url.Parse(trimmed); err == nil && u.Host != "" {
		dbName := strings.TrimPrefix(u.Path, "/")
		if dbName != "" {
			return u.Host + "/" + dbName
		}
		return u.Host
	}
	if cfg, err := pgxpool.ParseConfig(trimmed); err == nil && cfg != nil && cfg.ConnConfig != nil {
		return fmt.Sprintf("%s:%d/%s", cfg.ConnConfig.Host, cfg.ConnConfig.Port, cfg.ConnConfig.Database)
	}
	return fmt.Sprintf("%s:%d/%s", DefaultPGHost, DefaultPGPort, DefaultPGDatabase)
}

// TargetDialAddr 从 DSN 中提取用于局域网路由出口探测的 host:port 地址
func TargetDialAddr(dsn string) string {
	if cfg, err := pgxpool.ParseConfig(strings.TrimSpace(dsn)); err == nil && cfg != nil && cfg.ConnConfig != nil && cfg.ConnConfig.Host != "" {
		port := cfg.ConnConfig.Port
		if port == 0 {
			port = DefaultPGPort
		}
		return fmt.Sprintf("%s:%d", cfg.ConnConfig.Host, port)
	}
	return fmt.Sprintf("%s:%d", DefaultPGHost, DefaultPGPort)
}

// NewPool 创建带常驻长连接保活、超时控制与最大连接数限制的纯 Go pgxpool 连接池
func NewPool(ctx context.Context, dsn string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(strings.TrimSpace(dsn))
	if err != nil {
		return nil, fmt.Errorf("解析 PostgreSQL 连接串失败: %w", err)
	}
	cfg.MaxConns = DefaultMaxConns
	// 保持 1 条常驻长连接，避免 1G 网口打满时临时重新执行 TCP+PG 多次握手导致建连超时
	cfg.MinConns = 1
	cfg.MaxConnIdleTime = 10 * time.Minute
	cfg.HealthCheckPeriod = 45 * time.Second
	cfg.ConnConfig.ConnectTimeout = DefaultConnectTimeout
	dialer := &net.Dialer{
		Timeout:   DefaultConnectTimeout,
		KeepAlive: 15 * time.Second,
	}
	cfg.ConnConfig.DialFunc = dialer.DialContext

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("创建 PostgreSQL 连接池失败: %w", err)
	}
	pingCtx, cancel := context.WithTimeout(ctx, DefaultConnectTimeout)
	defer cancel()
	if err := pool.Ping(pingCtx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("连接 PostgreSQL 失败: %w", err)
	}
	return pool, nil
}
