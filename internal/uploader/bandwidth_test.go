package uploader

import (
	"context"
	"testing"
	"time"
)

func TestDynamicLimiterAndAdaptivePlan(t *testing.T) {
	lim := NewDynamicLimiter(1)
	if err := lim.Acquire(context.Background()); err != nil {
		t.Fatal(err)
	}

	acquiredSecond := make(chan struct{})
	go func() {
		if err := lim.Acquire(context.Background()); err == nil {
			close(acquiredSecond)
		}
	}()

	select {
	case <-acquiredSecond:
		t.Fatalf("并发为 1 时不应立即获取到第二个槽位")
	case <-time.After(40 * time.Millisecond):
	}

	lim.SetLimit(2)
	select {
	case <-acquiredSecond:
	case <-time.After(time.Second):
		t.Fatalf("扩容至 2 后等待协程未及时获取槽位")
	}
	lim.Release()
	lim.Release()

	// 验证上下文取消不阻塞
	_ = lim.Acquire(context.Background())
	_ = lim.Acquire(context.Background())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := lim.Acquire(ctx); err == nil {
		t.Fatalf("已取消 context 应立即返回错误")
	}
	lim.Release()
	lim.Release()

	// 验证 8 MiB 标准分片与按总流预算平摊并发计划
	small := BuildUploadPartPlan(4*1024*1024, 8)
	if small.PartCount != 1 || small.Parallel != 1 {
		t.Fatalf("小文件应直传: %+v", small)
	}
	large := BuildUploadPartPlan(2*1024*1024*1024, 12)
	if large.PartSize != DefaultPartSize || large.PartCount != 256 || large.Parallel != 12 {
		t.Fatalf("2 GiB 大文件应采用 8 MiB 分片与 12 路单包上限: %+v", large)
	}
	// 超过 10000 片阈值（>78 GiB）时应自动抬升分片尺寸满足 OSS 硬上限
	huge := BuildUploadPartPlan(90*1024*1024*1024, 12)
	if huge.PartSize <= DefaultPartSize || huge.PartCount >= 10000 {
		t.Fatalf("超大文件应自动抬升分片避免超过 10000 片: %+v", huge)
	}
	// 验证多包并发总流预算（单包 12 路、4 包每包 8 路、6 包每包 5 路）
	if got := CalcPerFileParallelLimit(1); got != 12 {
		t.Fatalf("1 包并发单文件流上限期望 12，实际 %d", got)
	}
	if got := CalcPerFileParallelLimit(4); got != 8 {
		t.Fatalf("4 包并发单文件流上限期望 8，实际 %d", got)
	}
	if got := CalcPerFileParallelLimit(6); got != 5 {
		t.Fatalf("6 包并发单文件流上限期望 5，实际 %d", got)
	}
}

func TestMeterWindowSmoothingAndReset(t *testing.T) {
	m := NewMeterWithWindow(30.0)
	now := nowFloatSec()
	// 注入 2 秒前到 1 秒前的 2 MiB 样本（模拟刚换包出现 1 秒空隙）
	m.mu.Lock()
	m.total = 2 * 1024 * 1024
	m.q = []meterPoint{
		{t: now - 2.0, total: 0},
		{t: now - 1.0, total: 2 * 1024 * 1024},
	}
	m.mu.Unlock()

	spd := m.Speed()
	// 2 MiB / 2s ≈ 1 MiB/s，包间短暂空隙不应归零
	if spd < 900*1024 || spd > 1200*1024 {
		t.Fatalf("30s 平滑窗速率异常: got=%.0f B/s, want ~1 MiB/s", spd)
	}

	// 超过整个窗口无新流量应归零
	m.mu.Lock()
	m.q = []meterPoint{
		{t: now - 40.0, total: 0},
		{t: now - 35.0, total: 2 * 1024 * 1024},
	}
	m.mu.Unlock()
	if got := m.Speed(); got != 0 {
		t.Fatalf("超过窗口停滞后速率应归零，实际=%.0f", got)
	}

	// Reset 应清零累计与采样
	m.Add(1024)
	m.Reset()
	if m.Total() != 0 || m.Speed() != 0 {
		t.Fatalf("Reset 后累计与速率应归零: total=%d speed=%.0f", m.Total(), m.Speed())
	}

	// 单 Meter 多窗口：短窗（5s）与长窗（30s）共享采样历史，互不破坏
	m.mu.Lock()
	m.total = 30 * 1024 * 1024
	m.q = []meterPoint{
		{t: now - 25.0, total: 0},
		{t: now - 10.0, total: 25 * 1024 * 1024},
		{t: now - 4.0, total: 26 * 1024 * 1024},
		{t: now - 1.0, total: 30 * 1024 * 1024},
	}
	m.mu.Unlock()
	spd30 := m.SpeedWindow(30.0)
	spd5 := m.SpeedWindow(5.0)
	if spd30 < 1.0*1024*1024 || spd30 > 1.4*1024*1024 {
		t.Fatalf("30s 窗口速率异常: got=%.0f", spd30)
	}
	if spd5 < 800*1024 || spd5 > 1.2*1024*1024 {
		t.Fatalf("5s 窗口速率异常: got=%.0f", spd5)
	}
}

func TestMeterHighFrequencyStreamingAccuracy(t *testing.T) {
	// 模拟流式 32 KiB 回调每 10ms 持续写入 1.2s，验证 0.5s 短窗不会因为原地覆盖末点时间戳而枯竭归零
	m := NewMeterWithWindow(5.0)
	const chunkBytes = 100 * 1024 // 100 KiB / 10ms => ~10 MiB/s
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	endAt := time.Now().Add(1200 * time.Millisecond)
	for time.Now().Before(endAt) {
		<-ticker.C
		m.Add(chunkBytes)
	}

	m.mu.Lock()
	points := len(m.q)
	m.mu.Unlock()
	if points < 8 {
		t.Fatalf("高频流式写入 1.2s 后应保留多个 100ms 采样桶，实际仅 %d 个点", points)
	}

	spdShort := m.SpeedWindow(0.5)
	if spdShort < 5*1024*1024 || spdShort > 16*1024*1024 {
		t.Fatalf("高频流式写入下 0.5s 实时速率异常（不应归零或失真）: got=%.2f MiB/s", spdShort/(1024*1024))
	}
	spdFull := m.SpeedWindow(1.0)
	if spdFull < 5*1024*1024 || spdFull > 16*1024*1024 {
		t.Fatalf("高频流式写入下 1.0s 速率异常: got=%.2f MiB/s", spdFull/(1024*1024))
	}
}
