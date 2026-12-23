package uploader

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestPauseWithModeImmediateAndAfterActive(t *testing.T) {
	mgr, err := NewManager(ManagerOptions{
		StateDir: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("NewManager 失败: %v", err)
	}
	defer mgr.Close()

	// 1) 无在途任务时 after_active 直接进入完全暂停
	snap := mgr.PauseWithMode(PauseModeAfterActive)
	if !snap.Paused || snap.PauseDraining {
		t.Fatalf("无在途任务时应直接完全暂停: paused=%v draining=%v", snap.Paused, snap.PauseDraining)
	}
	mgr.ResumeAll()

	// 2) 模拟存在 1 条在途任务，调用 after_active 应保留在途任务且不取消
	cancelled := false
	doneCh := make(chan struct{})
	h := &activeTaskHandle{
		cancel: func() {
			cancelled = true
			mgr.mu.Lock()
			delete(mgr.active, "task/ep1")
			mgr.mu.Unlock()
			select {
			case <-doneCh:
			default:
				close(doneCh)
			}
		},
		done: doneCh,
		root: "/mock/root",
	}
	mgr.mu.Lock()
	mgr.active["task/ep1"] = h
	mgr.mu.Unlock()

	snap = mgr.PauseWithMode(PauseModeAfterActive)
	if !snap.Paused || !snap.PauseDraining {
		t.Fatalf("有在途任务时 after_active 应进入等待暂停状态: paused=%v draining=%v", snap.Paused, snap.PauseDraining)
	}
	if cancelled {
		t.Fatalf("after_active 不应立即取消在途任务")
	}

	// 3) 从等待暂停切换为立即暂停，应立刻中止在途任务并清除 pauseDraining
	snap = mgr.PauseWithMode(PauseModeImmediate)
	if !cancelled {
		t.Fatalf("immediate 模式应立即取消在途任务")
	}
	if !snap.Paused || snap.PauseDraining {
		t.Fatalf("immediate 模式后应为完全暂停: paused=%v draining=%v", snap.Paused, snap.PauseDraining)
	}

	// 4) 模拟最后一条在途任务自然结束时自动收口 pauseDraining
	mgr.ResumeAll()
	doneCh2 := make(chan struct{})
	h2 := &activeTaskHandle{
		cancel: func() {},
		done:   doneCh2,
		root:   "/mock/root",
	}
	mgr.mu.Lock()
	mgr.active["task/ep2"] = h2
	mgr.mu.Unlock()

	snap = mgr.PauseWithMode(PauseModeAfterActive)
	if !snap.PauseDraining {
		t.Fatalf("应进入 pauseDraining")
	}
	mgr.mu.Lock()
	delete(mgr.active, "task/ep2")
	drained := mgr.finishPauseDrainingIfIdleLocked()
	mgr.mu.Unlock()
	if !drained {
		t.Fatalf("最后一条在途任务结束后应触发 drained=true")
	}
	snap = mgr.State()
	if !snap.Paused || snap.PauseDraining {
		t.Fatalf("收尾后应保持 paused=true 且 pauseDraining=false: paused=%v draining=%v", snap.Paused, snap.PauseDraining)
	}
}

func TestSafeEjectRootStopsTasksAndRespectsResult(t *testing.T) {
	rootDir := filepath.Join(t.TempDir(), "data_original")
	if err := os.MkdirAll(rootDir, 0o755); err != nil {
		t.Fatalf("创建临时目录失败: %v", err)
	}

	// 场景 A：卸载失败时应先停止在途任务，但保留挂载目录便于重试
	ejectErr := errors.New("磁盘正被其他程序占用")
	mgrFail, err := NewManager(ManagerOptions{
		StateDir: t.TempDir(),
		EjectDiskFunc: func(ctx context.Context, path string) (string, error) {
			return "E:", ejectErr
		},
	})
	if err != nil {
		t.Fatalf("NewManager 失败: %v", err)
	}
	defer mgrFail.Close()

	if _, err := mgrFail.AddRoot(context.Background(), rootDir); err != nil {
		t.Fatalf("AddRoot 失败: %v", err)
	}
	taskCancelled := false
	doneCh := make(chan struct{})
	mgrFail.mu.Lock()
	mgrFail.active["task/ep1"] = &activeTaskHandle{
		cancel: func() {
			taskCancelled = true
			mgrFail.mu.Lock()
			delete(mgrFail.active, "task/ep1")
			mgrFail.mu.Unlock()
			close(doneCh)
		},
		done: doneCh,
		root: rootDir,
	}
	mgrFail.mu.Unlock()

	if _, err := mgrFail.SafeEjectRoot(context.Background(), rootDir); err == nil {
		t.Fatalf("预期 SafeEjectRoot 返回错误")
	}
	if !taskCancelled {
		t.Fatalf("安全退出前应停止归属该目录的在途任务")
	}
	if len(mgrFail.library.Roots()) != 1 {
		t.Fatalf("磁盘卸载失败时应保留目录以便重试，实际剩余=%d", len(mgrFail.library.Roots()))
	}

	// 场景 B：卸载成功时应移除目录并返回结果
	mgrOK, err := NewManager(ManagerOptions{
		StateDir: t.TempDir(),
		EjectDiskFunc: func(ctx context.Context, path string) (string, error) {
			return "E:", nil
		},
	})
	if err != nil {
		t.Fatalf("NewManager 失败: %v", err)
	}
	defer mgrOK.Close()

	if _, err := mgrOK.AddRoot(context.Background(), rootDir); err != nil {
		t.Fatalf("AddRoot 失败: %v", err)
	}
	res, err := mgrOK.SafeEjectRoot(context.Background(), rootDir)
	if err != nil {
		t.Fatalf("SafeEjectRoot 失败: %v", err)
	}
	if res.DiskLabel != "E:" || len(res.EjectedRoots) != 1 {
		t.Fatalf("返回结果异常: %+v", res)
	}
	if len(mgrOK.library.Roots()) != 0 {
		t.Fatalf("卸载成功后应移除目录，实际剩余=%d", len(mgrOK.library.Roots()))
	}
}
