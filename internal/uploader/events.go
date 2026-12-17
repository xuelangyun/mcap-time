package uploader

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"time"
)

const (
	sseUpdateInterval    = 250 * time.Millisecond
	sseMinNotifyInterval = 250 * time.Millisecond
	sseHeartbeatInterval = 15 * time.Second
	sseClientBuffer      = 8
	sseWriteTimeout      = 10 * time.Second
	sseInitialLogLimit   = 250
	sseMaxLogHistory     = 2000
)

type sseClient struct {
	events chan []byte
	body   []byte
	logSeq uint64
}

// SSEHub 管理上传页的实时状态推送通道，仅在存在活跃任务及客户端时启用高频推送
type SSEHub struct {
	mu       sync.Mutex
	once     sync.Once
	notify   chan struct{}
	clients  map[*sseClient]struct{}
	snapshot func() (LiveStateSnapshot, []string, bool)
}

func newSSEHub(snapshotFn func() (LiveStateSnapshot, []string, bool)) *SSEHub {
	return &SSEHub{
		notify:   make(chan struct{}, 1),
		clients:  make(map[*sseClient]struct{}),
		snapshot: snapshotFn,
	}
}

// Notify 触发一次非阻塞状态推送检查
func (h *SSEHub) Notify() {
	if h == nil || h.notify == nil {
		return
	}
	select {
	case h.notify <- struct{}{}:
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

func computeLogDelta(prevSeq, curSeq uint64, allLogs []string) ([]string, bool) {
	retained := uint64(len(allLogs))
	if curSeq < retained || prevSeq > curSeq {
		return tailLines(allLogs, sseInitialLogLimit), true
	}
	firstSeq := curSeq - retained
	if prevSeq < firstSeq {
		return tailLines(allLogs, sseInitialLogLimit), true
	}
	start := int(prevSeq - firstSeq)
	return append([]string(nil), allLogs[start:]...), false
}

func encodeSSEFrame(snap LiveStateSnapshot, bodyWithoutLogs []byte, logs []string, reset bool) ([]byte, error) {
	if !reset && len(logs) == 0 {
		frame := make([]byte, 0, len(bodyWithoutLogs)+32)
		frame = append(frame, "event: state\ndata: "...)
		frame = append(frame, bodyWithoutLogs...)
		frame = append(frame, '\n', '\n')
		return frame, nil
	}
	snap.Logs = logs
	snap.LogsReset = reset
	raw, err := json.Marshal(snap)
	if err != nil {
		return nil, err
	}
	frame := make([]byte, 0, len(raw)+32)
	frame = append(frame, "event: state\ndata: "...)
	frame = append(frame, raw...)
	frame = append(frame, '\n', '\n')
	return frame, nil
}

func (h *SSEHub) subscribe(ctx context.Context) (<-chan []byte, func(), error) {
	snap, allLogs, _ := h.snapshot()
	snap.Logs = nil
	snap.LogsReset = false
	baseBody, err := json.Marshal(snap)
	if err != nil {
		return nil, nil, err
	}
	initialFrame, err := encodeSSEFrame(snap, baseBody, tailLines(allLogs, sseInitialLogLimit), true)
	if err != nil {
		return nil, nil, err
	}
	cli := &sseClient{
		events: make(chan []byte, sseClientBuffer),
		body:   baseBody,
		logSeq: snap.LogSeq,
	}
	cli.events <- initialFrame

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
		cli    *sseClient
		body   []byte
		logSeq uint64
	}
	cursors := make([]cursor, 0, n)
	for c := range h.clients {
		cursors = append(cursors, cursor{cli: c, body: c.body, logSeq: c.logSeq})
	}
	h.mu.Unlock()

	snap, allLogs, active := h.snapshot()
	if len(cursors) == 0 {
		return active
	}
	snap.Logs = nil
	snap.LogsReset = false
	baseBody, err := json.Marshal(snap)
	if err != nil {
		return active
	}

	var sharedFrame []byte
	type delivery struct {
		cli   *sseClient
		frame []byte
	}
	var out []delivery

	for _, cur := range cursors {
		delta, reset := computeLogDelta(cur.logSeq, snap.LogSeq, allLogs)
		bodyChanged := !bytes.Equal(cur.body, baseBody)
		if !bodyChanged && !reset && len(delta) == 0 {
			continue
		}
		var frame []byte
		if !reset && len(delta) == 0 {
			if sharedFrame == nil {
				sharedFrame, err = encodeSSEFrame(snap, baseBody, nil, false)
				if err != nil {
					continue
				}
			}
			frame = sharedFrame
		} else {
			frame, err = encodeSSEFrame(snap, baseBody, delta, reset)
			if err != nil {
				continue
			}
		}
		out = append(out, delivery{cli: cur.cli, frame: frame})
	}

	h.mu.Lock()
	for _, d := range out {
		if _, exists := h.clients[d.cli]; !exists {
			continue
		}
		select {
		case d.cli.events <- d.frame:
			d.cli.body = baseBody
			d.cli.logSeq = snap.LogSeq
		default:
			delete(h.clients, d.cli)
			close(d.cli.events)
		}
	}
	h.mu.Unlock()
	return active
}

func (h *SSEHub) run(ctx context.Context) {
	var activeTicker *time.Ticker
	var tickCh <-chan time.Time
	var coalesceTimer *time.Timer
	var coalesceCh <-chan time.Time
	var lastPush time.Time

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

	doFlush := func() {
		if coalesceTimer != nil {
			coalesceTimer.Stop()
			coalesceCh = nil
		}
		lastPush = time.Now()
		active := h.flush()
		syncTicker(active)
	}

	_, _, initActive := h.snapshot()
	syncTicker(initActive)

	for {
		select {
		case <-ctx.Done():
			if coalesceTimer != nil {
				coalesceTimer.Stop()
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
			doFlush()
		case <-coalesceCh:
			doFlush()
		case <-h.notify:
			elapsed := time.Since(lastPush)
			if elapsed >= sseMinNotifyInterval {
				doFlush()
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
