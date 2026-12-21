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

func TestCoordinatorEvictPathCancelsInflightAndClearsCache(t *testing.T) {
	coord := NewCoordinator(DefaultConfig())
	dir := "/data/taskA/ep01"
	file := "/data/taskA/ep01/demo_FIN.mcap"
	otherFile := "/data/taskA/ep02/other_FIN.mcap"

	pKey := ProbeKey{FilePath: file, ModNano: 1, FileSize: 10, RequestTopic: "auto"}
	coord.PutProbe(pKey, ProbeMeta{Mode: "mp4", Topic: "/cam/video"})
	otherKey := MP4Key{FilePath: otherFile, ModNano: 1, FileSize: 10, Topic: "/cam/video"}
	coord.PutMP4(otherKey, []byte("KEEP"), time.Unix(100, 0))

	started := make(chan struct{})
	canceled := make(chan struct{})
	errCh := make(chan error, 1)
	key := MP4Key{FilePath: file, ModNano: 1, FileSize: 10, Topic: "/cam/video"}

	go func() {
		_, _, err := coord.DoMP4(context.Background(), key, func(ctx context.Context) ([]byte, time.Time, error) {
			close(started)
			<-ctx.Done()
			close(canceled)
			return nil, time.Time{}, ctx.Err()
		})
		errCh <- err
	}()

	<-started
	coord.EvictPath(context.Background(), dir)

	select {
	case <-canceled:
	case <-time.After(time.Second):
		t.Fatalf("expected in-flight DoMP4 to be canceled by EvictPath")
	}
	if err := <-errCh; err == nil {
		t.Fatalf("expected DoMP4 to return cancellation error")
	}
	if _, ok := coord.GetProbe(pKey); ok {
		t.Fatalf("expected probe cache under evicted dir to be cleared")
	}
	if _, _, ok := coord.GetMP4(otherKey); !ok {
		t.Fatalf("expected unrelated cached MP4 to remain")
	}
}

func TestCoordinatorCancelPrefetchStopsPrefetchOnlyAndKeepsForeground(t *testing.T) {
	coord := NewCoordinator(DefaultConfig())

	// 1. 纯后台预热在途任务，调用 CancelPrefetch 应立即中止
	prefKey := MP4Key{FilePath: "/data/pref_only.mcap", ModNano: 1, FileSize: 10, Topic: "/cam/video"}
	prefStarted := make(chan struct{})
	prefCanceled := make(chan struct{})
	go func() {
		_, _, _ = coord.DoMP4Prefetch(context.Background(), prefKey, func(ctx context.Context) ([]byte, time.Time, error) {
			close(prefStarted)
			<-ctx.Done()
			close(prefCanceled)
			return nil, time.Time{}, ctx.Err()
		})
	}()
	<-prefStarted
	coord.CancelPrefetch()
	select {
	case <-prefCanceled:
	case <-time.After(time.Second):
		t.Fatalf("expected prefetch-only DoMP4Prefetch to be canceled by CancelPrefetch")
	}

	// 2. 预热在途被前台 DoMP4 接入后自动提升，CancelPrefetch 不应中止该任务
	sharedKey := MP4Key{FilePath: "/data/shared.mcap", ModNano: 2, FileSize: 20, Topic: "/cam/video"}
	sharedStarted := make(chan struct{})
	releaseBuild := make(chan struct{})
	fgRes := make(chan string, 1)

	go func() {
		_, _, _ = coord.DoMP4Prefetch(context.Background(), sharedKey, func(ctx context.Context) ([]byte, time.Time, error) {
			close(sharedStarted)
			select {
			case <-ctx.Done():
				return nil, time.Time{}, ctx.Err()
			case <-releaseBuild:
				return []byte("PROMOTED_OK"), time.Unix(200, 0), nil
			}
		})
	}()
	<-sharedStarted

	go func() {
		data, _, err := coord.DoMP4(context.Background(), sharedKey, func(ctx context.Context) ([]byte, time.Time, error) {
			return nil, time.Time{}, nil
		})
		if err != nil {
			fgRes <- "ERR:" + err.Error()
			return
		}
		fgRes <- string(data)
	}()

	time.Sleep(25 * time.Millisecond)
	coord.CancelPrefetch()
	close(releaseBuild)

	select {
	case got := <-fgRes:
		if got != "PROMOTED_OK" {
			t.Fatalf("expected promoted foreground DoMP4 to succeed, got %q", got)
		}
	case <-time.After(time.Second):
		t.Fatalf("timeout waiting for promoted foreground DoMP4")
	}
}

func TestComputeMP4BudgetAndEnvOverride(t *testing.T) {
	const mib = int64(1 << 20)
	const gib = uint64(1 << 30)

	cases := []struct {
		name        string
		totalPhys   uint64
		wantBytes   int64
		wantEntries int
	}{
		{"unknown", 0, 384 * mib, 16},
		{"4GiB", 4 * gib, 384 * mib, 16},
		{"8GiB", 8 * gib, 512 * mib, 16},
		{"12GiB", 12 * gib, 768 * mib, 16},
		{"16GiB", 16 * gib, 1024 * mib, 16},
		{"24GiB", 24 * gib, 1536 * mib, 16},
		{"32GiB", 32 * gib, 1536 * mib, 16},
	}
	for _, tc := range cases {
		gotBytes, gotEntries := computeMP4Budget(tc.totalPhys)
		if gotBytes != tc.wantBytes || gotEntries != tc.wantEntries {
			t.Fatalf("%s: got (%d MiB, %d), want (%d MiB, %d)",
				tc.name, gotBytes/mib, gotEntries, tc.wantBytes/mib, tc.wantEntries)
		}
	}

	if b, ok := parseEnvCacheBytes("2048"); !ok || b != 2048*mib {
		t.Fatalf("expected 2048 MiB, got (%d, %v)", b/mib, ok)
	}
	if b, ok := parseEnvCacheBytes("16"); !ok || b != minManualMP4CacheBytes {
		t.Fatalf("expected clamped min %d MiB, got (%d, %v)", minManualMP4CacheBytes/mib, b/mib, ok)
	}
	if b, ok := parseEnvCacheBytes("99999"); !ok || b != maxManualMP4CacheBytes {
		t.Fatalf("expected clamped max %d MiB, got (%d, %v)", maxManualMP4CacheBytes/mib, b/mib, ok)
	}
	if _, ok := parseEnvCacheBytes("invalid"); ok {
		t.Fatalf("expected invalid env value to be ignored")
	}
}

func TestPutMP4EvictionByteAccounting(t *testing.T) {
	coord := NewCoordinator(Config{MP4MaxEntries: 4, MP4MaxBytes: 10})
	k1 := MP4Key{FilePath: "1.mcap", ModNano: 1, FileSize: 1, Topic: "t"}
	k2 := MP4Key{FilePath: "2.mcap", ModNano: 1, FileSize: 1, Topic: "t"}
	k3 := MP4Key{FilePath: "3.mcap", ModNano: 1, FileSize: 1, Topic: "t"}

	coord.PutMP4(k1, []byte("12345"), time.Unix(1, 0))
	coord.PutMP4(k2, []byte("67890"), time.Unix(2, 0))
	coord.PutMP4(k3, []byte("abcd"), time.Unix(3, 0))

	if _, _, ok := coord.GetMP4(k1); ok {
		t.Fatalf("expected oldest key k1 to be evicted")
	}
	if _, _, ok := coord.GetMP4(k2); !ok {
		t.Fatalf("expected k2 to remain cached")
	}
	if _, _, ok := coord.GetMP4(k3); !ok {
		t.Fatalf("expected k3 to remain cached")
	}
	coord.mp4Mu.Lock()
	gotBytes := coord.mp4Bytes
	coord.mp4Mu.Unlock()
	if gotBytes != 9 {
		t.Fatalf("expected mp4Bytes=9 after eviction, got %d", gotBytes)
	}
}
