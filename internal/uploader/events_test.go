package uploader

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func parseSSEFrame(t *testing.T, frame []byte) (string, []byte) {
	t.Helper()
	text := string(frame)
	var eventName string
	var dataLine string
	for _, line := range strings.Split(text, "\n") {
		if strings.HasPrefix(line, "event: ") {
			eventName = strings.TrimPrefix(line, "event: ")
		} else if strings.HasPrefix(line, "data: ") {
			dataLine = strings.TrimPrefix(line, "data: ")
		}
	}
	if eventName == "" || dataLine == "" {
		t.Fatalf("invalid SSE frame: %q", text)
	}
	return eventName, []byte(dataLine)
}

func TestSSEHubThreeChannelsAndEpisodesOmission(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var libVer atomic.Uint64
	libVer.Store(1)
	var tasksVer atomic.Uint64
	tasksVer.Store(1)
	var paused atomic.Bool
	var progress atomic.Int64
	progress.Store(25)

	logBuf := newLogBuffer(64)
	logBuf.Append("init-log")

	hub := newSSEHub(
		func() (LiveStateSnapshot, bool) {
			return LiveStateSnapshot{
				Paused:       paused.Load(),
				TasksVersion: tasksVer.Load(),
				Tasks: []UploadTaskState{
					{ID: "t1/u1", Status: "queued"},
				},
				Library: LibrarySnapshot{
					Version: libVer.Load(),
					Root:    "/data",
					Episodes: []EpisodeRow{
						{ID: "t1/u1", Directory: "/data/t1/u1", FileName: "a.FIN.mcap", Size: 1024, Status: "pass"},
					},
				},
			}, false
		},
		func() (LiveProgressSnapshot, bool) {
			p := float64(progress.Load()) / 100.0
			return LiveProgressSnapshot{
				Paused: paused.Load(),
				Summary: UploadSummaryStats{
					LiveProgress: p,
					ActiveCount:  1,
				},
				ActiveTasks: []ActiveTaskProgress{
					{ID: "t1/u1", Status: "uploading", Progress: p},
				},
			}, false
		},
		func(epIDs, taskIDs []string) (LivePatchSnapshot, bool) {
			patch := LivePatchSnapshot{
				Paused: paused.Load(),
				Summary: UploadSummaryStats{
					UploadedCount: len(epIDs),
				},
			}
			for _, id := range epIDs {
				patch.Episodes = append(patch.Episodes, EpisodeRow{
					ID: id, Status: "pass", Uploaded: true,
				})
			}
			for _, id := range taskIDs {
				patch.Tasks = append(patch.Tasks, UploadTaskState{
					ID: id, Status: "completed", Progress: 1,
				})
			}
			return patch, false
		},
		logBuf,
	)

	ch, unsub, err := hub.subscribe(ctx)
	if err != nil {
		t.Fatalf("subscribe failed: %v", err)
	}
	defer unsub()

	readFrame := func() (string, []byte) {
		select {
		case frame, ok := <-ch:
			if !ok {
				t.Fatal("channel closed unexpectedly")
			}
			return parseSSEFrame(t, frame)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for SSE frame")
			return "", nil
		}
	}

	// 1. 建连首帧应依次下发全量 state（含 episodes）与初始 log
	ev1, data1 := readFrame()
	if ev1 != "state" {
		t.Fatalf("expected initial state event, got %q", ev1)
	}
	var initSnap LiveStateSnapshot
	if err := json.Unmarshal(data1, &initSnap); err != nil {
		t.Fatalf("unmarshal initial state: %v", err)
	}
	if len(initSnap.Library.Episodes) != 1 || initSnap.Library.EpisodesOmitted {
		t.Fatalf("expected full episodes in initial state, got len=%d omitted=%v", len(initSnap.Library.Episodes), initSnap.Library.EpisodesOmitted)
	}
	if bytes.Contains(data1, []byte("relativeDirectory")) || bytes.Contains(data1, []byte("startTimeUnix")) {
		t.Fatalf("internal EpisodeRow fields should not be serialized: %s", string(data1))
	}

	ev2, _ := readFrame()
	if ev2 != "log" {
		t.Fatalf("expected initial log event, got %q", ev2)
	}

	// 2. 轻量进度推送应走独立 event: progress，不携带 episodes
	hub.NotifyProgress()
	ev3, data3 := readFrame()
	if ev3 != "progress" {
		t.Fatalf("expected progress event, got %q", ev3)
	}
	var prog LiveProgressSnapshot
	if err := json.Unmarshal(data3, &prog); err != nil {
		t.Fatalf("unmarshal progress: %v", err)
	}
	if len(prog.ActiveTasks) != 1 || prog.ActiveTasks[0].ID != "t1/u1" {
		t.Fatalf("unexpected activeTasks: %+v", prog.ActiveTasks)
	}

	// 3. 结构状态变化但 Library.Version / TasksVersion 未变时，event: state 应同时省略 episodes 与 tasks
	paused.Store(true)
	hub.Notify()
	ev4, data4 := readFrame()
	if ev4 != "state" {
		t.Fatalf("expected compact state event, got %q", ev4)
	}
	var compactSnap LiveStateSnapshot
	if err := json.Unmarshal(data4, &compactSnap); err != nil {
		t.Fatalf("unmarshal compact state: %v", err)
	}
	if !compactSnap.Library.EpisodesOmitted || len(compactSnap.Library.Episodes) != 0 {
		t.Fatalf("expected episodes omitted when libVersion unchanged, got len=%d omitted=%v", len(compactSnap.Library.Episodes), compactSnap.Library.EpisodesOmitted)
	}
	if !compactSnap.TasksOmitted || len(compactSnap.Tasks) != 0 {
		t.Fatalf("expected tasks omitted when tasksVersion unchanged, got len=%d omitted=%v", len(compactSnap.Tasks), compactSnap.TasksOmitted)
	}

	// 4. 单条状态变更应走独立 event: patch，仅携带脏 ID 对应完整对象（不产生空 patch 帧）
	hub.NotifyEpisodePatch("t1/u1")
	hub.NotifyTaskPatch("t1/u1")
	gotEpPatch := false
	gotTaskPatch := false
	for !gotEpPatch || !gotTaskPatch {
		evPatch, dataPatch := readFrame()
		if evPatch != "patch" {
			t.Fatalf("expected patch event, got %q", evPatch)
		}
		var patchSnap LivePatchSnapshot
		if err := json.Unmarshal(dataPatch, &patchSnap); err != nil {
			t.Fatalf("unmarshal patch: %v", err)
		}
		if len(patchSnap.Episodes) == 0 && len(patchSnap.Tasks) == 0 {
			t.Fatalf("unexpected empty patch frame: %s", string(dataPatch))
		}
		for _, ep := range patchSnap.Episodes {
			if ep.ID == "t1/u1" && ep.Uploaded {
				gotEpPatch = true
			}
		}
		for _, task := range patchSnap.Tasks {
			if task.ID == "t1/u1" && task.Status == "completed" {
				gotTaskPatch = true
			}
		}
	}

	// 5. Library.Version 变更后，event: state 应重新携带完整 episodes（同时仍省略未变的 tasks）
	libVer.Store(2)
	hub.Notify()
	ev5, data5 := readFrame()
	if ev5 != "state" {
		t.Fatalf("expected full state event after libVer bump, got %q", ev5)
	}
	var fullSnap LiveStateSnapshot
	if err := json.Unmarshal(data5, &fullSnap); err != nil {
		t.Fatalf("unmarshal full state: %v", err)
	}
	if fullSnap.Library.EpisodesOmitted || len(fullSnap.Library.Episodes) != 1 {
		t.Fatalf("expected full episodes after libVer bump, got len=%d omitted=%v", len(fullSnap.Library.Episodes), fullSnap.Library.EpisodesOmitted)
	}
	if !fullSnap.TasksOmitted || len(fullSnap.Tasks) != 0 {
		t.Fatalf("expected tasks still omitted when only libVer bumped, got len=%d omitted=%v", len(fullSnap.Tasks), fullSnap.TasksOmitted)
	}
}

func TestUploadLibraryInPlaceMutationsEmitPatchWithoutVersionBump(t *testing.T) {
	root := t.TempDir()
	epDir := filepath.Join(root, "taskA", "ep1")
	if err := os.MkdirAll(epDir, 0o755); err != nil {
		t.Fatalf("mkdir epDir: %v", err)
	}
	finPath := filepath.Join(epDir, "demo.FIN.mcap")
	if err := os.WriteFile(finPath, []byte("mcap-stub"), 0o644); err != nil {
		t.Fatalf("write fin: %v", err)
	}

	lib := NewUploadLibrary()
	var mutated []string
	lib.SetOnEpisodeMutated(func(id string) {
		mutated = append(mutated, id)
	})
	if _, err := lib.Open(root); err != nil {
		t.Fatalf("open root: %v", err)
	}
	v0 := lib.Version()

	if err := lib.MarkAccepted("taskA/ep1"); err != nil {
		t.Fatalf("MarkAccepted: %v", err)
	}
	if lib.Version() != v0 {
		t.Fatalf("expected MarkAccepted not to bump structural version: v0=%d got=%d", v0, lib.Version())
	}
	if len(mutated) != 1 || mutated[0] != "taskA/ep1" {
		t.Fatalf("expected MarkAccepted to emit patch callback once, got %v", mutated)
	}
	// 幂等重复调用不应重复触发回调
	if err := lib.MarkAccepted("taskA/ep1"); err != nil {
		t.Fatalf("MarkAccepted repeat: %v", err)
	}
	if len(mutated) != 1 {
		t.Fatalf("expected repeat MarkAccepted not to emit callback, got %v", mutated)
	}

	if _, err := lib.ConfirmUploaded("taskA/ep1", UploadConfirmation{
		UploadID:    "u1",
		Prefix:      "p/u1",
		CompletedAt: "2026-12-19T00:00:00Z",
	}); err != nil {
		t.Fatalf("ConfirmUploaded: %v", err)
	}
	if lib.Version() != v0 || len(mutated) != 2 {
		t.Fatalf("expected ConfirmUploaded to emit patch without version bump: v0=%d got=%d mutated=%v", v0, lib.Version(), mutated)
	}

	lib.ApplyCloudStatus("taskA/ep1", "pending")
	if lib.Version() != v0 || len(mutated) != 3 {
		t.Fatalf("expected ApplyCloudStatus to emit patch without version bump: v0=%d got=%d mutated=%v", v0, lib.Version(), mutated)
	}
	ep, err := lib.Locate("taskA/ep1")
	if err != nil {
		t.Fatalf("Locate: %v", err)
	}
	if ep.Status != "pending" || ep.Uploaded {
		t.Fatalf("unexpected episode state after ApplyCloudStatus: %+v", ep)
	}
}

func TestCloudUpdateUploadStatePersistControlsTaskChange(t *testing.T) {
	var stateCalls atomic.Int32
	var taskCalls atomic.Int32
	var lastTaskID string
	cli, err := NewCloudClient(CloudClientOptions{
		StateDir: t.TempDir(),
		OnChange: func() {
			stateCalls.Add(1)
		},
		OnTaskChange: func(id string) {
			lastTaskID = id
			taskCalls.Add(1)
		},
	})
	if err != nil {
		t.Fatalf("NewCloudClient: %v", err)
	}
	stateCalls.Store(0)
	taskCalls.Store(0)

	// 高频内存进度更新（persist=false）不应触发 OnChange 或 OnTaskChange
	cli.UpdateUploadState("t1/u1", func(st *UploadTaskState) {
		st.Status = "uploading"
		st.TransferredBytes = 4096
		st.TotalBytes = 8192
		st.Progress = 0.5
	}, false)
	if stateCalls.Load() != 0 || taskCalls.Load() != 0 {
		t.Fatalf("expected persist=false not to trigger callbacks, got state=%d task=%d", stateCalls.Load(), taskCalls.Load())
	}

	// 状态跃迁（persist=true）应仅触发 OnTaskChange，不触发全量 OnChange
	cli.UpdateUploadState("t1/u1", func(st *UploadTaskState) {
		st.Status = "completed"
		st.Progress = 1
	}, true)
	if stateCalls.Load() != 0 || taskCalls.Load() != 1 || lastTaskID != "t1/u1" {
		t.Fatalf("expected persist=true to trigger OnTaskChange(t1/u1) only, got state=%d task=%d id=%q", stateCalls.Load(), taskCalls.Load(), lastTaskID)
	}
}

func TestOSSTransferRunWithRetryHandlesInternalCanceled(t *testing.T) {
	cli := &OSSTransferClient{}

	// 1. 外层 ctx 未取消时，SDK 内部并发分片连带返回的 context.Canceled 应允许文件内重试
	attempts := 0
	err := cli.runWithRetry(context.Background(), func() error {
		attempts++
		if attempts == 1 {
			return context.Canceled
		}
		return nil
	})
	if err != nil {
		t.Fatalf("expected internal context.Canceled to retry and succeed, got %v", err)
	}
	if attempts != 2 {
		t.Fatalf("expected 2 attempts, got %d", attempts)
	}

	// 2. 外层 ctx 已取消时，应立即中止且不再重试
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	canceledAttempts := 0
	err = cli.runWithRetry(canceledCtx, func() error {
		canceledAttempts++
		return context.Canceled
	})
	if err == nil {
		t.Fatalf("expected canceled parent ctx to return error")
	}
	if canceledAttempts != 0 {
		t.Fatalf("expected 0 attempts when parent ctx already canceled, got %d", canceledAttempts)
	}
}
