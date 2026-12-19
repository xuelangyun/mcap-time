package uploader

import (
	"bytes"
	"context"
	"encoding/json"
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
	var paused atomic.Bool
	var progress atomic.Int64
	progress.Store(25)

	logBuf := newLogBuffer(64)
	logBuf.Append("init-log")

	hub := newSSEHub(
		func() (LiveStateSnapshot, bool) {
			return LiveStateSnapshot{
				Paused: paused.Load(),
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

	// 3. 结构状态变化但 Library.Version 未变时，event: state 应省略 episodes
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

	// 4. Library.Version 变更后，event: state 应重新携带完整 episodes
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
}
