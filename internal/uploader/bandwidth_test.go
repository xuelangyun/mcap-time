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

	// 验证自适应分片计划
	small := BuildUploadPartPlan(4*1024*1024, 8)
	if small.PartCount != 1 || small.Parallel != 1 {
		t.Fatalf("小文件应直传: %+v", small)
	}
	large := BuildUploadPartPlan(2*1024*1024*1024, 12)
	if large.PartSize < adaptiveMinPartSize || large.PartCount <= 1 || large.Parallel <= 1 {
		t.Fatalf("大文件分片计划异常: %+v", large)
	}
}
