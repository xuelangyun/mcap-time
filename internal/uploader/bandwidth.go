package uploader

import (
	"context"
	"sync"
	"time"
)

// DynamicLimiter 是支持动态调整并发上限并感知 Context 取消的信号量（参考 umi_upload）
type DynamicLimiter struct {
	mu      sync.Mutex
	active  int
	limit   int
	changed chan struct{}
}

// NewDynamicLimiter 创建初始并发容量为 limit 的动态信号量
func NewDynamicLimiter(limit int) *DynamicLimiter {
	if limit < 1 {
		limit = 1
	}
	return &DynamicLimiter{
		limit:   limit,
		changed: make(chan struct{}),
	}
}

func (l *DynamicLimiter) notifyLocked() {
	close(l.changed)
	l.changed = make(chan struct{})
}

// Acquire 申请一个并发执行槽位，在上下文取消时立即返回错误
func (l *DynamicLimiter) Acquire(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		l.mu.Lock()
		if err := ctx.Err(); err != nil {
			l.mu.Unlock()
			return err
		}
		if l.active < l.limit {
			l.active++
			l.mu.Unlock()
			return nil
		}
		ch := l.changed
		l.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ch:
		}
	}
}

// Release 归还一个并发槽位并唤醒等待协程
func (l *DynamicLimiter) Release() {
	l.mu.Lock()
	if l.active > 0 {
		l.active--
	}
	l.notifyLocked()
	l.mu.Unlock()
}

// SetLimit 动态调整并发上限，不会中断已获得槽位的在途任务
func (l *DynamicLimiter) SetLimit(limit int) {
	if limit < 1 {
		limit = 1
	}
	l.mu.Lock()
	l.limit = limit
	l.notifyLocked()
	l.mu.Unlock()
}

// Stats 返回当前活跃数与上限
func (l *DynamicLimiter) Stats() (active, limit int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.active, l.limit
}

type meterPoint struct {
	t     float64
	total int64
}

// Meter 按指定滑动窗口计算真实网络发送吞吐（字节/秒）
type Meter struct {
	mu    sync.Mutex
	win   float64
	q     []meterPoint
	total int64
}

// NewMeter 创建 5 秒滑动窗口速率计量器（用于实时速率展示）
func NewMeter() *Meter {
	return NewMeterWithWindow(5.0)
}

// NewMeterWithWindow 创建自定义窗口秒数的滑动速率计量器（如 30 秒平滑窗用于总剩余时间估算）
func NewMeterWithWindow(winSec float64) *Meter {
	if winSec <= 0 {
		winSec = 5.0
	}
	return &Meter{win: winSec}
}

func nowFloatSec() float64 {
	return float64(time.Now().UnixNano()) / 1e9
}

// Reset 清空滑动采样队列与累计字节（新批次开始或暂停时调用，避免沿用历史速率）
func (m *Meter) Reset() {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.q = nil
	m.total = 0
	m.mu.Unlock()
}

// Add 累加实际网络发送字节数
func (m *Meter) Add(n int64) {
	if m == nil || n <= 0 {
		return
	}
	now := nowFloatSec()
	m.mu.Lock()
	prevTotal := m.total
	m.total += n
	// 若距离上一次采样已超过完整窗口，丢弃过期历史并重新建立基线
	if len(m.q) > 0 && now-m.q[len(m.q)-1].t > m.win {
		m.q = nil
	}
	if len(m.q) == 0 {
		// 首次采样记录基线与当前值，避免首块流量在计算差值时被忽略
		m.q = append(m.q,
			meterPoint{t: now, total: prevTotal},
			meterPoint{t: now, total: m.total},
		)
	} else if len(m.q) >= 2 && now-m.q[len(m.q)-2].t < 0.1 {
		// 以倒数第二个已定型采样点为锚按 100ms 桶原地合并，
		// 避免高频流式回调持续覆盖末点时间戳导致滑窗永远只有 2 个点并在 5s 后速率归零
		m.q[len(m.q)-1] = meterPoint{t: now, total: m.total}
	} else {
		m.q = append(m.q, meterPoint{t: now, total: m.total})
	}
	for len(m.q) > 2 && now-m.q[0].t > m.win*2 {
		m.q = m.q[1:]
	}
	m.mu.Unlock()
}

// Total 返回累计真实网络流量字节数
func (m *Meter) Total() int64 {
	if m == nil {
		return 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.total
}

// Speed 返回计量器默认窗口内的平均吞吐（B/s）
func (m *Meter) Speed() float64 {
	if m == nil {
		return 0
	}
	return m.SpeedWindow(m.win)
}

// SpeedWindow 返回最近 winSec 秒窗口内的平均吞吐（B/s），不破坏更长窗口的采样历史
func (m *Meter) SpeedWindow(winSec float64) float64 {
	if m == nil {
		return 0
	}
	if winSec <= 0 {
		winSec = m.win
	}
	now := nowFloatSec()
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.q) == 0 {
		return 0
	}
	// 超过计量器最大窗口没有任何字节推进视为停滞，速率归零
	if now-m.q[len(m.q)-1].t > m.win {
		m.q = m.q[len(m.q)-1:]
		return 0
	}
	// 仅裁剪超出计量器最大窗口的旧点，保留短窗口查询所需的历史采样
	for len(m.q) > 1 && now-m.q[0].t > m.win {
		m.q = m.q[1:]
	}
	startIdx := 0
	for startIdx < len(m.q)-1 && now-m.q[startIdx].t > winSec {
		startIdx++
	}
	if len(m.q)-startIdx < 2 {
		return 0
	}
	dt := now - m.q[startIdx].t
	if dt < 0.3 {
		return 0
	}
	diff := m.q[len(m.q)-1].total - m.q[startIdx].total
	if diff <= 0 || dt <= 0 {
		return 0
	}
	return float64(diff) / dt
}
