package qcmedia

import (
	"bytes"
	"context"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestBufferedReadSeeker(t *testing.T) {
	payload := bytes.Repeat([]byte("0123456789ABCDEF"), 4096) // 64 KiB
	rs := NewBufferedReadSeeker(bytes.NewReader(payload), 4096)

	// 1. 顺序小块读取
	buf := make([]byte, 300)
	n, err := io.ReadFull(rs, buf)
	if err != nil || n != 300 {
		t.Fatalf("initial read failed: n=%d err=%v", n, err)
	}
	if !bytes.Equal(buf, payload[:300]) {
		t.Fatalf("initial read data mismatch")
	}

	// 2. 窗口内 Seek 回退并重读
	pos, err := rs.Seek(128, io.SeekStart)
	if err != nil || pos != 128 {
		t.Fatalf("seek inside window failed: pos=%d err=%v", pos, err)
	}
	buf2 := make([]byte, 256)
	if _, err := io.ReadFull(rs, buf2); err != nil {
		t.Fatalf("read inside window failed: %v", err)
	}
	if !bytes.Equal(buf2, payload[128:384]) {
		t.Fatalf("window seek data mismatch")
	}

	// 3. 跨窗口大块读取
	if _, err := rs.Seek(10000, io.SeekStart); err != nil {
		t.Fatalf("seek far failed: %v", err)
	}
	big := make([]byte, 8192)
	if _, err := io.ReadFull(rs, big); err != nil {
		t.Fatalf("big read failed: %v", err)
	}
	if !bytes.Equal(big, payload[10000:18192]) {
		t.Fatalf("big read data mismatch")
	}

	// 4. SeekEnd 读取末尾字节
	endPos, err := rs.Seek(-32, io.SeekEnd)
	if err != nil || endPos != int64(len(payload)-32) {
		t.Fatalf("seek end failed: pos=%d err=%v", endPos, err)
	}
	tail := make([]byte, 32)
	if _, err := io.ReadFull(rs, tail); err != nil {
		t.Fatalf("tail read failed: %v", err)
	}
	if !bytes.Equal(tail, payload[len(payload)-32:]) {
		t.Fatalf("tail read data mismatch")
	}
}

func TestCoordinatorSingleflightMP4(t *testing.T) {
	coord := NewCoordinator(DefaultConfig())
	key := MP4Key{
		FilePath: "/tmp/demo.mcap",
		ModNano:  123456,
		FileSize: 1024,
		Topic:    "/cam_head_f/stereo_color_l/video",
	}

	var calls atomic.Int32
	var wg sync.WaitGroup
	const concurrency = 4
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			data, _, err := coord.DoMP4(context.Background(), key, func(ctx context.Context) ([]byte, time.Time, error) {
				calls.Add(1)
				time.Sleep(40 * time.Millisecond)
				return []byte("MP4_BYTES"), time.Unix(1000, 0), nil
			})
			if err != nil {
				t.Errorf("DoMP4 err: %v", err)
				return
			}
			if string(data) != "MP4_BYTES" {
				t.Errorf("unexpected data: %q", string(data))
			}
		}()
	}
	wg.Wait()

	if got := calls.Load(); got != 1 {
		t.Fatalf("expected singleflight buildFn called once, got %d", got)
	}
	// 再次访问应直接命中内存缓存，不再触发 buildFn
	if _, _, err := coord.DoMP4(context.Background(), key, func(ctx context.Context) ([]byte, time.Time, error) {
		calls.Add(1)
		return nil, time.Time{}, nil
	}); err != nil {
		t.Fatalf("cached DoMP4 failed: %v", err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("expected cache hit with 0 extra builds, got %d", got)
	}
}

func TestCoordinatorPrefetchForegroundPriorityAndCancel(t *testing.T) {
	coord := NewCoordinator(Config{PrefetchWorkers: 2})
	coord.EnterForeground()

	var started atomic.Int32
	done := make(chan struct{}, 2)
	coord.Prefetch([]PrefetchItem{
		{FilePath: "a.mcap"},
		{FilePath: "b.mcap"},
	}, func(ctx context.Context, item PrefetchItem) error {
		started.Add(1)
		done <- struct{}{}
		return nil
	})

	// 前台活跃时，后台预热应自动让路不抢占
	time.Sleep(40 * time.Millisecond)
	if got := started.Load(); got != 0 {
		t.Fatalf("expected prefetch paused while foreground active, started=%d", got)
	}

	coord.LeaveForeground()
	for i := 0; i < 2; i++ {
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatalf("prefetch did not resume after foreground idle")
		}
	}
	coord.CancelPrefetch()
}
