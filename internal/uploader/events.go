package uploader

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"sort"
	"sync"
	"time"
)

const (
	sseUpdateInterval    = 500 * time.Millisecond
	sseMinNotifyInterval = 250 * time.Millisecond
	sseHeartbeatInterval = 15 * time.Second
	sseClientBuffer      = 16
	sseWriteTimeout      = 10 * time.Second
	sseInitialLogLimit   = 250
	sseMaxLogHistory     = 2000
)

type logEventPayload struct {
	Seq   uint64   `json:"seq"`
	Logs  []string `json:"logs,omitempty"`
	Reset bool     `json:"reset,omitempty"`
}

// logBuffer 独立维护实时上传日志与单调序号，与 Manager 主锁和全量状态快照解耦。
type logBuffer struct {
	mu         sync.Mutex
	lines      []string
	seq        uint64
	maxHistory int
}

func newLogBuffer(maxHistory int) *logBuffer {
	if maxHistory <= 0 {
		maxHistory = sseMaxLogHistory
	}
	return &logBuffer{maxHistory: maxHistory}
}

func (b *logBuffer) Append(line string) uint64 {
	b.mu.Lock()
	b.lines = append(b.lines, line)
	b.seq++
	if len(b.lines) > b.maxHistory {
		b.lines = append([]string(nil), b.lines[len(b.lines)-b.maxHistory:]...)
	}
	seq := b.seq
	b.mu.Unlock()
	return seq
}

func (b *logBuffer) Clear() uint64 {
	b.mu.Lock()
	b.lines = nil
	b.seq++
	seq := b.seq
	b.mu.Unlock()
	return seq
}

func (b *logBuffer) Tail(limit int) ([]string, uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return tailLines(b.lines, limit), b.seq
}

func (b *logBuffer) DeltaSince(prevSeq uint64, limit int) ([]string, uint64, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if prevSeq == b.seq {
		return nil, b.seq, false
	}
	delta, reset := computeLogDelta(prevSeq, b.seq, b.lines, limit)
	return delta, b.seq, reset
}

type sseClient struct {
	events       chan []byte
	stateBody    []byte
	libVersion   uint64
	tasksVersion uint64
	progressBody []byte
	logSeq       uint64
}

// SSEHub 管理上传页的四通道实时推送：低频结构状态（event: state）、单条状态增量补丁（event: patch）、高频轻量进度（event: progress）与独立日志（event: log）
type SSEHub struct {
	mu             sync.Mutex
	once           sync.Once
	notify         chan struct{}
	patchNotify    chan struct{}
	progressNotify chan struct{}
	logNotify      chan struct{}
	clients        map[*sseClient]struct{}
	snapshot       func() (LiveStateSnapshot, bool)
	progressFn     func() (LiveProgressSnapshot, bool)
	patchFn        func(episodeIDs, taskIDs []string) (LivePatchSnapshot, bool)
	logBuf         *logBuffer
	dirtyMu        sync.Mutex
	dirtyEpisodes  map[string]struct{}
	dirtyTasks     map[string]struct{}
}

func newSSEHub(
	snapshotFn func() (LiveStateSnapshot, bool),
	progressFn func() (LiveProgressSnapshot, bool),
	patchFn func(episodeIDs, taskIDs []string) (LivePatchSnapshot, bool),
	logBuf *logBuffer,
) *SSEHub {
	return &SSEHub{
		notify:         make(chan struct{}, 1),
		patchNotify:    make(chan struct{}, 1),
		progressNotify: make(chan struct{}, 1),
		logNotify:      make(chan struct{}, 1),
		clients:        make(map[*sseClient]struct{}),
		snapshot:       snapshotFn,
		progressFn:     progressFn,
		patchFn:        patchFn,
		logBuf:         logBuf,
		dirtyEpisodes:  make(map[string]struct{}),
		dirtyTasks:     make(map[string]struct{}),
	}
}

// Notify 触发一次非阻塞结构状态推送（目录/登录/配置/批量核对等结构性变更）
func (h *SSEHub) Notify() {
	if h == nil || h.notify == nil {
		return
	}
	select {
	case h.notify <- struct{}{}:
	default:
	}
}

// NotifyEpisodePatch 记录单条目录条目脏 ID 并触发轻量增量推送（event: patch）
func (h *SSEHub) NotifyEpisodePatch(id string) {
	if h == nil || h.patchNotify == nil {
		return
	}
	if id != "" {
		h.dirtyMu.Lock()
		h.dirtyEpisodes[id] = struct{}{}
		h.dirtyMu.Unlock()
	}
	select {
	case h.patchNotify <- struct{}{}:
	default:
	}
}

// NotifyTaskPatch 记录单条上传任务脏 ID 并触发轻量增量推送（event: patch）
func (h *SSEHub) NotifyTaskPatch(id string) {
	if h == nil || h.patchNotify == nil {
		return
	}
	if id != "" {
		h.dirtyMu.Lock()
		h.dirtyTasks[id] = struct{}{}
		h.dirtyMu.Unlock()
	}
	select {
	case h.patchNotify <- struct{}{}:
	default:
	}
}

// NotifyProgress 触发一次非阻塞轻量进度推送（扫描进度/上传进度，不序列化全量状态与 episodes）
func (h *SSEHub) NotifyProgress() {
	if h == nil || h.progressNotify == nil {
		return
	}
	select {
	case h.progressNotify <- struct{}{}:
	default:
	}
}

// NotifyLog 触发一次独立日志增量推送（不重算、不序列化全量状态快照）
func (h *SSEHub) NotifyLog() {
	if h == nil || h.logNotify == nil {
		return
	}
	select {
	case h.logNotify <- struct{}{}:
	default:
	}
}

func (h *SSEHub) startLoop(ctx context.Context) {
	h.once.Do(func() {
		go h.run(ctx)
	})
}

func (h *SSEHub) hasClients() bool {
	h.mu.Lock()
	n := len(h.clients)
	h.mu.Unlock()
	return n > 0
}

func tailLines(lines []string, max int) []string {
	if len(lines) <= max {
		return append([]string(nil), lines...)
	}
	return append([]string(nil), lines[len(lines)-max:]...)
}

func computeLogDelta(prevSeq, curSeq uint64, allLogs []string, limit int) ([]string, bool) {
	if limit <= 0 {
		limit = sseInitialLogLimit
	}
	retained := uint64(len(allLogs))
	if curSeq < retained || prevSeq > curSeq {
		return tailLines(allLogs, limit), true
	}
	firstSeq := curSeq - retained
	if prevSeq < firstSeq {
		return tailLines(allLogs, limit), true
	}
	start := int(prevSeq - firstSeq)
	return append([]string(nil), allLogs[start:]...), false
}

func encodeStateFrame(bodyWithoutLogs []byte) []byte {
	frame := make([]byte, 0, len(bodyWithoutLogs)+32)
	frame = append(frame, "event: state\ndata: "...)
	frame = append(frame, bodyWithoutLogs...)
	frame = append(frame, '\n', '\n')
	return frame
}

func encodeProgressFrame(body []byte) []byte {
	frame := make([]byte, 0, len(body)+36)
	frame = append(frame, "event: progress\ndata: "...)
	frame = append(frame, body...)
	frame = append(frame, '\n', '\n')
	return frame
}

func encodePatchFrame(body []byte) []byte {
	frame := make([]byte, 0, len(body)+32)
	frame = append(frame, "event: patch\ndata: "...)
	frame = append(frame, body...)
	frame = append(frame, '\n', '\n')
	return frame
}

func encodeLogFrame(seq uint64, logs []string, reset bool) ([]byte, error) {
	raw, err := json.Marshal(logEventPayload{
		Seq:   seq,
		Logs:  logs,
		Reset: reset,
	})
	if err != nil {
		return nil, err
	}
	frame := make([]byte, 0, len(raw)+32)
	frame = append(frame, "event: log\ndata: "...)
	frame = append(frame, raw...)
	frame = append(frame, '\n', '\n')
	return frame, nil
}

func (h *SSEHub) subscribe(ctx context.Context) (<-chan []byte, func(), error) {
	snap, _ := h.snapshot()
	snap.Logs = nil
	snap.LogsReset = false
	snap.LogSeq = 0
	baseBody, err := json.Marshal(snap)
	if err != nil {
		return nil, nil, err
	}
	initialStateFrame := encodeStateFrame(baseBody)
	compactInit := snap
	compactInit.Library.Episodes = nil
	compactInit.Library.EpisodesOmitted = true
	compactInit.Tasks = nil
	compactInit.TasksOmitted = true
	compactInitBody, err := json.Marshal(compactInit)
	if err != nil {
		return nil, nil, err
	}

	var initLogs []string
	var initSeq uint64
	if h.logBuf != nil {
		initLogs, initSeq = h.logBuf.Tail(sseInitialLogLimit)
	}
	initialLogFrame, err := encodeLogFrame(initSeq, initLogs, true)
	if err != nil {
		return nil, nil, err
	}
	cli := &sseClient{
		events:       make(chan []byte, sseClientBuffer),
		stateBody:    compactInitBody,
		libVersion:   snap.Library.Version,
		tasksVersion: snap.TasksVersion,
		logSeq:       initSeq,
	}
	cli.events <- initialStateFrame
	cli.events <- initialLogFrame

	h.mu.Lock()
	h.clients[cli] = struct{}{}
	h.mu.Unlock()
	h.startLoop(ctx)
	h.Notify()

	unsub := func() {
		h.mu.Lock()
		if _, exists := h.clients[cli]; exists {
			delete(h.clients, cli)
			close(cli.events)
		}
		h.mu.Unlock()
		h.Notify()
	}
	return cli.events, unsub, nil
}

func (h *SSEHub) flush() bool {
	h.mu.Lock()
	n := len(h.clients)
	type cursor struct {
		cli          *sseClient
		stateBody    []byte
		libVersion   uint64
		tasksVersion uint64
	}
	cursors := make([]cursor, 0, n)
	for c := range h.clients {
		cursors = append(cursors, cursor{
			cli:          c,
			stateBody:    c.stateBody,
			libVersion:   c.libVersion,
			tasksVersion: c.tasksVersion,
		})
	}
	h.mu.Unlock()

	snap, active := h.snapshot()
	if len(cursors) == 0 {
		return active
	}
	snap.Logs = nil
	snap.LogsReset = false
	snap.LogSeq = 0
	libVer := snap.Library.Version
	tasksVer := snap.TasksVersion
	compactSnap := snap
	compactSnap.Library.Episodes = nil
	compactSnap.Library.EpisodesOmitted = true
	compactSnap.Tasks = nil
	compactSnap.TasksOmitted = true
	compactBody, err := json.Marshal(compactSnap)
	if err != nil {
		return active
	}

	var compactFrame []byte
	var epOnlyFrame []byte
	var tasksOnlyFrame []byte
	var fullFrame []byte

	ensureCompactFrame := func() []byte {
		if compactFrame == nil {
			compactFrame = encodeStateFrame(compactBody)
		}
		return compactFrame
	}
	ensureVariantFrame := func(needEp, needTasks bool) ([]byte, error) {
		switch {
		case needEp && needTasks:
			if fullFrame != nil {
				return fullFrame, nil
			}
			raw, err := json.Marshal(snap)
			if err != nil {
				return nil, err
			}
			fullFrame = encodeStateFrame(raw)
			return fullFrame, nil
		case needEp:
			if epOnlyFrame != nil {
				return epOnlyFrame, nil
			}
			s := snap
			s.Tasks = nil
			s.TasksOmitted = true
			raw, err := json.Marshal(s)
			if err != nil {
				return nil, err
			}
			epOnlyFrame = encodeStateFrame(raw)
			return epOnlyFrame, nil
		default:
			if tasksOnlyFrame != nil {
				return tasksOnlyFrame, nil
			}
			s := snap
			s.Library.Episodes = nil
			s.Library.EpisodesOmitted = true
			raw, err := json.Marshal(s)
			if err != nil {
				return nil, err
			}
			tasksOnlyFrame = encodeStateFrame(raw)
			return tasksOnlyFrame, nil
		}
	}

	type delivery struct {
		cli          *sseClient
		body         []byte
		frame        []byte
		libVersion   uint64
		tasksVersion uint64
	}
	var out []delivery
	for _, cur := range cursors {
		needEp := cur.libVersion != libVer
		needTasks := cur.tasksVersion != tasksVer
		if !needEp && !needTasks {
			if bytes.Equal(cur.stateBody, compactBody) {
				continue
			}
			out = append(out, delivery{
				cli:          cur.cli,
				body:         compactBody,
				frame:        ensureCompactFrame(),
				libVersion:   libVer,
				tasksVersion: tasksVer,
			})
			continue
		}
		frame, err := ensureVariantFrame(needEp, needTasks)
		if err != nil {
			continue
		}
		out = append(out, delivery{
			cli:          cur.cli,
			body:         compactBody,
			frame:        frame,
			libVersion:   libVer,
			tasksVersion: tasksVer,
		})
	}
	if len(out) == 0 {
		return active
	}

	h.mu.Lock()
	for _, d := range out {
		if _, exists := h.clients[d.cli]; !exists {
			continue
		}
		select {
		case d.cli.events <- d.frame:
			d.cli.stateBody = d.body
			d.cli.libVersion = d.libVersion
			d.cli.tasksVersion = d.tasksVersion
		default:
			delete(h.clients, d.cli)
			close(d.cli.events)
		}
	}
	h.mu.Unlock()
	return active
}

func (h *SSEHub) drainDirtyIDs() ([]string, []string) {
	h.dirtyMu.Lock()
	var epIDs []string
	if len(h.dirtyEpisodes) > 0 {
		epIDs = make([]string, 0, len(h.dirtyEpisodes))
		for id := range h.dirtyEpisodes {
			epIDs = append(epIDs, id)
		}
		clear(h.dirtyEpisodes)
	}
	var taskIDs []string
	if len(h.dirtyTasks) > 0 {
		taskIDs = make([]string, 0, len(h.dirtyTasks))
		for id := range h.dirtyTasks {
			taskIDs = append(taskIDs, id)
		}
		clear(h.dirtyTasks)
	}
	h.dirtyMu.Unlock()
	sort.Strings(epIDs)
	sort.Strings(taskIDs)
	return epIDs, taskIDs
}

func (h *SSEHub) flushPatch() (bool, bool) {
	epIDs, taskIDs := h.drainDirtyIDs()
	if len(epIDs) == 0 && len(taskIDs) == 0 {
		return false, false
	}
	if h.patchFn == nil {
		return h.flush(), true
	}
	h.mu.Lock()
	targets := make([]*sseClient, 0, len(h.clients))
	for c := range h.clients {
		targets = append(targets, c)
	}
	h.mu.Unlock()

	patch, active := h.patchFn(epIDs, taskIDs)
	if len(targets) == 0 {
		return active, true
	}
	raw, err := json.Marshal(patch)
	if err != nil {
		return active, true
	}
	frame := encodePatchFrame(raw)

	h.mu.Lock()
	for _, cli := range targets {
		if _, exists := h.clients[cli]; !exists {
			continue
		}
		select {
		case cli.events <- frame:
		default:
			delete(h.clients, cli)
			close(cli.events)
		}
	}
	h.mu.Unlock()
	return active, true
}

func (h *SSEHub) flushProgress() bool {
	if h.progressFn == nil {
		return h.flush()
	}
	h.mu.Lock()
	type cursor struct {
		cli          *sseClient
		progressBody []byte
	}
	cursors := make([]cursor, 0, len(h.clients))
	for c := range h.clients {
		cursors = append(cursors, cursor{cli: c, progressBody: c.progressBody})
	}
	h.mu.Unlock()

	prog, active := h.progressFn()
	if len(cursors) == 0 {
		return active
	}
	raw, err := json.Marshal(prog)
	if err != nil {
		return active
	}

	var sharedFrame []byte
	var targets []*sseClient
	for _, cur := range cursors {
		if bytes.Equal(cur.progressBody, raw) {
			continue
		}
		if sharedFrame == nil {
			sharedFrame = encodeProgressFrame(raw)
		}
		targets = append(targets, cur.cli)
	}
	if len(targets) == 0 {
		return active
	}

	h.mu.Lock()
	for _, cli := range targets {
		if _, exists := h.clients[cli]; !exists {
			continue
		}
		select {
		case cli.events <- sharedFrame:
			cli.progressBody = raw
		default:
			delete(h.clients, cli)
			close(cli.events)
		}
	}
	h.mu.Unlock()
	return active
}

func (h *SSEHub) flushLogs() {
	if h.logBuf == nil {
		return
	}
	h.mu.Lock()
	type logCursor struct {
		cli    *sseClient
		logSeq uint64
	}
	cursors := make([]logCursor, 0, len(h.clients))
	for c := range h.clients {
		cursors = append(cursors, logCursor{cli: c, logSeq: c.logSeq})
	}
	h.mu.Unlock()
	if len(cursors) == 0 {
		return
	}

	type delivery struct {
		cli   *sseClient
		frame []byte
		seq   uint64
	}
	var out []delivery
	for _, cur := range cursors {
		delta, curSeq, reset := h.logBuf.DeltaSince(cur.logSeq, sseInitialLogLimit)
		if !reset && len(delta) == 0 {
			continue
		}
		frame, err := encodeLogFrame(curSeq, delta, reset)
		if err != nil {
			continue
		}
		out = append(out, delivery{cli: cur.cli, frame: frame, seq: curSeq})
	}
	if len(out) == 0 {
		return
	}

	h.mu.Lock()
	for _, d := range out {
		if _, exists := h.clients[d.cli]; !exists {
			continue
		}
		select {
		case d.cli.events <- d.frame:
			d.cli.logSeq = d.seq
		default:
			delete(h.clients, d.cli)
			close(d.cli.events)
		}
	}
	h.mu.Unlock()
}

func (h *SSEHub) run(ctx context.Context) {
	var activeTicker *time.Ticker
	var tickCh <-chan time.Time
	var coalesceTimer *time.Timer
	var coalesceCh <-chan time.Time
	var patchCoalesceTimer *time.Timer
	var patchCoalesceCh <-chan time.Time
	var progCoalesceTimer *time.Timer
	var progCoalesceCh <-chan time.Time
	var lastPush time.Time
	var lastPatchPush time.Time
	var lastProgPush time.Time

	stopTicker := func() {
		if activeTicker != nil {
			activeTicker.Stop()
			activeTicker = nil
			tickCh = nil
		}
	}
	defer stopTicker()

	syncTicker := func(active bool) {
		if h.hasClients() && active {
			if activeTicker == nil {
				activeTicker = time.NewTicker(sseUpdateInterval)
				tickCh = activeTicker.C
			}
			return
		}
		stopTicker()
	}

	doFlushState := func() {
		if coalesceTimer != nil {
			coalesceTimer.Stop()
			coalesceCh = nil
		}
		lastPush = time.Now()
		active := h.flush()
		syncTicker(active)
	}

	doFlushPatch := func() {
		if patchCoalesceTimer != nil {
			patchCoalesceTimer.Stop()
			patchCoalesceCh = nil
		}
		if active, sent := h.flushPatch(); sent {
			lastPatchPush = time.Now()
			syncTicker(active)
		}
	}

	doFlushProgress := func() {
		if progCoalesceTimer != nil {
			progCoalesceTimer.Stop()
			progCoalesceCh = nil
		}
		lastProgPush = time.Now()
		active := h.flushProgress()
		syncTicker(active)
	}

	if h.progressFn != nil {
		_, initActive := h.progressFn()
		syncTicker(initActive)
	} else {
		_, initActive := h.snapshot()
		syncTicker(initActive)
	}

	for {
		select {
		case <-ctx.Done():
			if coalesceTimer != nil {
				coalesceTimer.Stop()
			}
			if patchCoalesceTimer != nil {
				patchCoalesceTimer.Stop()
			}
			if progCoalesceTimer != nil {
				progCoalesceTimer.Stop()
			}
			stopTicker()
			h.mu.Lock()
			for c := range h.clients {
				delete(h.clients, c)
				close(c.events)
			}
			h.mu.Unlock()
			return
		case <-tickCh:
			doFlushProgress()
		case <-progCoalesceCh:
			doFlushProgress()
		case <-patchCoalesceCh:
			doFlushPatch()
		case <-coalesceCh:
			doFlushState()
		case <-h.logNotify:
			h.flushLogs()
		case <-h.patchNotify:
			// 单条状态跃迁增量补丁按 sseMinNotifyInterval（250ms）合并，避免高频并发完成时发碎帧
			elapsed := time.Since(lastPatchPush)
			if elapsed >= sseMinNotifyInterval {
				doFlushPatch()
				continue
			}
			if patchCoalesceCh == nil {
				wait := sseMinNotifyInterval - elapsed
				if patchCoalesceTimer == nil {
					patchCoalesceTimer = time.NewTimer(wait)
				} else {
					patchCoalesceTimer.Reset(wait)
				}
				patchCoalesceCh = patchCoalesceTimer.C
			}
		case <-h.progressNotify:
			// 高频进度推送统一按 sseUpdateInterval（500ms）节流合并，控制长连接累计流量
			elapsed := time.Since(lastProgPush)
			if elapsed >= sseUpdateInterval {
				doFlushProgress()
				continue
			}
			if progCoalesceCh == nil {
				wait := sseUpdateInterval - elapsed
				if progCoalesceTimer == nil {
					progCoalesceTimer = time.NewTimer(wait)
				} else {
					progCoalesceTimer.Reset(wait)
				}
				progCoalesceCh = progCoalesceTimer.C
			}
		case <-h.notify:
			elapsed := time.Since(lastPush)
			if elapsed >= sseMinNotifyInterval {
				doFlushState()
				continue
			}
			if coalesceCh == nil {
				wait := sseMinNotifyInterval - elapsed
				if coalesceTimer == nil {
					coalesceTimer = time.NewTimer(wait)
				} else {
					coalesceTimer.Reset(wait)
				}
				coalesceCh = coalesceTimer.C
			}
		}
	}
}

func writeSSE(w http.ResponseWriter, rc *http.ResponseController, data []byte) error {
	_ = rc.SetWriteDeadline(time.Now().Add(sseWriteTimeout))
	_, err := w.Write(data)
	if err == nil {
		err = rc.Flush()
	}
	_ = rc.SetWriteDeadline(time.Time{})
	return err
}

// ServeSSE 提供 /api/upload/events 实时状态事件流（SSE）
func (m *Manager) ServeSSE(w http.ResponseWriter, r *http.Request) {
	rc := http.NewResponseController(w)
	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache, no-transform")
	w.Header().Set("X-Accel-Buffering", "no")
	if writeSSE(w, rc, []byte("retry: 2000\n\n")) != nil {
		return
	}
	ch, unsub, err := m.sse.subscribe(m.ctx)
	if err != nil {
		return
	}
	defer unsub()

	hb := time.NewTicker(sseHeartbeatInterval)
	defer hb.Stop()

	initial, open := <-ch
	if !open || writeSSE(w, rc, initial) != nil {
		return
	}
	hb.Reset(sseHeartbeatInterval)

	for {
		select {
		case <-r.Context().Done():
			return
		case <-m.ctx.Done():
			return
		case frame, open := <-ch:
			if !open || writeSSE(w, rc, frame) != nil {
				return
			}
			hb.Reset(sseHeartbeatInterval)
		case <-hb.C:
			if writeSSE(w, rc, []byte(": keep-alive\n\n")) != nil {
				return
			}
		}
	}
}
