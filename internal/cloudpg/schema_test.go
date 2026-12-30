package cloudpg

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"
)

func TestConfigAndIdentity(t *testing.T) {
	if got := DefaultDSN(); !strings.Contains(got, "10.20.100.10:5432/prt_galbot_task") {
		t.Fatalf("默认 DSN 异常: %s", got)
	}
	if got := DatabaseLabel(DefaultDSN()); got != "10.20.100.10:5432/prt_galbot_task" {
		t.Fatalf("DatabaseLabel 异常: %s", got)
	}
	if got := ResolveDSN("postgres://u:p@127.0.0.1:5432/db"); got != "postgres://u:p@127.0.0.1:5432/db" {
		t.Fatalf("CLI 参数优先级异常: %s", got)
	}

	// 验证 off / disabled 等关闭标记在 CLI 与环境变量中的优先级和语义
	for _, raw := range []string{"off", "OFF", " disabled ", "none", "false", "0"} {
		if !IsDisabledDSN(raw) {
			t.Fatalf("IsDisabledDSN(%q) 应返回 true", raw)
		}
		if got := ResolveDSN(raw); got != "" {
			t.Fatalf("ResolveDSN(%q) 应返回空字符串以禁用 PG，实际 %q", raw, got)
		}
	}
	t.Setenv("MCAP_PG_DSN", "disabled")
	if got := ResolveDSN(""); got != "" {
		t.Fatalf("环境变量 MCAP_PG_DSN=disabled 时 ResolveDSN 应返回空字符串，实际 %q", got)
	}
	if got := ResolveDSN("postgres://u:p@127.0.0.1:5432/db"); got != "postgres://u:p@127.0.0.1:5432/db" {
		t.Fatalf("CLI 显式 DSN 应覆盖 MCAP_PG_DSN=disabled，实际 %q", got)
	}
	t.Setenv("MCAP_PG_DSN", "postgres://env:env@127.0.0.1:5432/envdb")
	if got := ResolveDSN("off"); got != "" {
		t.Fatalf("CLI -pg-dsn=off 应覆盖环境变量 MCAP_PG_DSN，实际 %q", got)
	}

	id1 := ResolveClientIdentity("test-v1", DefaultDSN())
	id2 := ResolveClientIdentity("test-v1", DefaultDSN())
	if !strings.HasPrefix(id1.ClientID, "node_") || len(id1.ClientID) != 21 {
		t.Fatalf("ClientID 格式异常: %q", id1.ClientID)
	}
	if id1.ClientID != id2.ClientID {
		t.Fatalf("同一机器 ClientID 不稳定: %q vs %q", id1.ClientID, id2.ClientID)
	}
	if id1.Hostname == "" {
		t.Fatalf("Hostname 不应为空")
	}
}

func TestLiveEnsureSchemaAndComments(t *testing.T) {
	if os.Getenv("MCAP_PG_VERIFY_LIVE") != "1" {
		t.Skip("设置 MCAP_PG_VERIFY_LIVE=1 时执行线上 PG 建表与注释验收")
	}
	ctx := context.Background()
	pool, err := NewPool(ctx, ResolveDSN(""))
	if err != nil {
		t.Fatalf("连接线上 PG 失败: %v", err)
	}
	defer pool.Close()

	if err := EnsureSchema(ctx, pool); err != nil {
		t.Fatalf("EnsureSchema 失败: %v", err)
	}

	expectedTables := []string{
		"mcap_client_nodes",
		"mcap_episodes",
		"mcap_episode_metadata",
		"mcap_episode_video_topics",
		"mcap_episode_status_logs",
		"mcap_upload_records",
		"mcap_netdisk_route_leases",
	}
	for _, tbl := range expectedTables {
		var tblComment string
		err := pool.QueryRow(ctx, `
			SELECT COALESCE(obj_description(c.oid, 'pg_class'), '')
			FROM pg_class c
			JOIN pg_namespace n ON n.oid = c.relnamespace
			WHERE n.nspname = 'public' AND c.relname = $1 AND c.relkind = 'r'
		`, tbl).Scan(&tblComment)
		if err != nil {
			t.Fatalf("表 %s 不存在或查询失败: %v", tbl, err)
		}
		if strings.TrimSpace(tblComment) == "" {
			t.Fatalf("表 %s 缺少表级中文注释", tbl)
		}

		rows, err := pool.Query(ctx, `
			SELECT a.attname, COALESCE(col_description(c.oid, a.attnum), '')
			FROM pg_attribute a
			JOIN pg_class c ON c.oid = a.attrelid
			JOIN pg_namespace n ON n.oid = c.relnamespace
			WHERE n.nspname = 'public' AND c.relname = $1 AND a.attnum > 0 AND NOT a.attisdropped
			ORDER BY a.attnum
		`, tbl)
		if err != nil {
			t.Fatalf("查询表 %s 字段注释失败: %v", tbl, err)
		}
		colCount := 0
		for rows.Next() {
			var colName, colComment string
			if err := rows.Scan(&colName, &colComment); err != nil {
				rows.Close()
				t.Fatalf("扫描字段注释失败: %v", err)
			}
			colCount++
			if strings.TrimSpace(colComment) == "" {
				rows.Close()
				t.Fatalf("表 %s 字段 %s 缺少列级中文注释", tbl, colName)
			}
		}
		rows.Close()
		if colCount == 0 {
			t.Fatalf("表 %s 字段数为 0", tbl)
		}
		t.Logf("表 %s 校验通过：%d 列均含中文注释（表注释：%s）", tbl, colCount, tblComment)
	}
}

func TestNetdiskLeaseOfflineFastFallback(t *testing.T) {
	// 构造离线状态的 Manager（online=false, pool=nil），验证所有租约操作 0ms 快速返回不阻塞
	mgr := &Manager{
		identity: ClientNodeIdentity{
			ClientID: "node_offline_test",
			Hostname: "PC-OFFLINE",
			LocalIP:  "127.0.0.1",
		},
		wakeCh: make(chan struct{}, 1),
	}

	start := time.Now()
	acq := mgr.TryAcquireNetdiskIntranetLease(context.Background(), DefaultNetdiskIntranetLeaseTTL)
	qRes := mgr.QueryNetdiskIntranetLease(context.Background())
	relErr := mgr.ReleaseNetdiskIntranetLease(context.Background())
	elapsed := time.Since(start)

	if acq.PGOnline || acq.Acquired {
		t.Fatalf("PG 离线时 TryAcquire 应返回 PGOnline=false, Acquired=false，实际 %+v", acq)
	}
	if qRes.PGOnline || qRes.Acquired {
		t.Fatalf("PG 离线时 Query 应返回 PGOnline=false, Acquired=false，实际 %+v", qRes)
	}
	if relErr != nil {
		t.Fatalf("PG 离线时 Release 应安全无错返回，实际 %v", relErr)
	}
	if elapsed > 200*time.Millisecond {
		t.Fatalf("PG 离线时租约调用不应阻塞等待网络超时，实际耗时 %v", elapsed)
	}

	// 验证带宽拥塞导致偶发超时（DeadlineExceeded）需连续 3 次才熔断为离线，单次抖动不误判离线
	onlineMgr := &Manager{online: true}
	if offline := onlineMgr.recordQueryFailure(context.DeadlineExceeded); offline || !onlineMgr.online {
		t.Fatalf("第 1 次查询超时不应直接判离线")
	}
	if offline := onlineMgr.recordQueryFailure(context.DeadlineExceeded); offline || !onlineMgr.online {
		t.Fatalf("第 2 次查询超时不应直接判离线")
	}
	onlineMgr.recordQuerySuccess()
	if offline := onlineMgr.recordQueryFailure(context.DeadlineExceeded); offline || !onlineMgr.online {
		t.Fatalf("成功重置计数后第 1 次超时不应判离线")
	}
	_ = onlineMgr.recordQueryFailure(context.DeadlineExceeded)
	if offline := onlineMgr.recordQueryFailure(context.DeadlineExceeded); !offline || onlineMgr.online {
		t.Fatalf("连续 3 次超时后应熔断进入离线态")
	}
}
