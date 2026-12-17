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

// Meter 按 5 秒滑动窗口计算真实网络发送吞吐（字节/秒）
type Meter struct {
	mu    sync.Mutex
	win   float64
	q     []meterPoint
	total int64
}

// NewMeter 创建 5 秒滑动窗口速率计量器
func NewMeter() *Meter {
	return &Meter{win: 5.0}
}

func nowFloatSec() float64 {
	return float64(time.Now().UnixNano()) / 1e9
}

// Add 累加实际网络发送字节数
func (m *Meter) Add(n int64) {
	if m == nil || n <= 0 {
		return
	}
	now := nowFloatSec()
	m.mu.Lock()
	m.total += n
	m.q = append(m.q, meterPoint{t: now, total: m.total})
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

// Speed 返回最近 5 秒窗口内的平均吞吐（B/s）
func (m *Meter) Speed() float64 {
	if m == nil {
		return 0
	}
	now := nowFloatSec()
	m.mu.Lock()
	defer m.mu.Unlock()
	for len(m.q) > 1 && now-m.q[0].t > m.win {
		m.q = m.q[1:]
	}
	if len(m.q) == 0 || now-m.q[0].t < 0.3 {
		return 0
	}
	dt := now - m.q[0].t
	diff := m.q[len(m.q)-1].total - m.q[0].total
	if diff <= 0 || dt <= 0 {
		return 0
	}
	return float64(diff) / dt
}
