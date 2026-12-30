package netdisk

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// WSClient 是零第三方依赖的 RFC 6455 WebSocket 客户端，用于订阅 file-sync /ws 实时事件流
type WSClient struct {
	client  *DaemonClient
	onEvent func(WSEvent)
	onState func(connected bool)
}

// NewWSClient 创建自动重连的守护进程 WebSocket 订阅客户端
func NewWSClient(client *DaemonClient, onEvent func(WSEvent), onState func(bool)) *WSClient {
	return &WSClient{
		client:  client,
		onEvent: onEvent,
		onState: onState,
	}
}

// Run 持续维持 WebSocket 连接并在断线后指数退避重连，直至 ctx 取消
func (w *WSClient) Run(ctx context.Context) {
	backoff := time.Second
	for {
		if ctx.Err() != nil {
			return
		}
		_ = w.connectAndRead(ctx)
		if w.onState != nil {
			w.onState(false)
		}
		if ctx.Err() != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		if backoff < 5*time.Second {
			backoff += time.Second
		}
	}
}

func (w *WSClient) connectAndRead(ctx context.Context) error {
	host, port, token := w.client.Target()
	addr := net.JoinHostPort(host, fmt.Sprintf("%d", port))

	var dialer net.Dialer
	dialer.Timeout = 5 * time.Second
	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return err
	}
	defer conn.Close()

	stopWatch := make(chan struct{})
	defer close(stopWatch)
	go func() {
		select {
		case <-ctx.Done():
			_ = conn.Close()
		case <-stopWatch:
		}
	}()

	keyBytes := make([]byte, 16)
	_, _ = rand.Read(keyBytes)
	wsKey := base64.StdEncoding.EncodeToString(keyBytes)

	path := "/ws"
	if token != "" {
		path += "?access_token=" + url.QueryEscape(token)
	}

	reqLines := []string{
		fmt.Sprintf("GET %s HTTP/1.1", path),
		fmt.Sprintf("Host: %s", addr),
		"Upgrade: websocket",
		"Connection: Upgrade",
		fmt.Sprintf("Sec-WebSocket-Key: %s", wsKey),
		"Sec-WebSocket-Version: 13",
		fmt.Sprintf("Origin: http://%s", addr),
		"",
		"",
	}
	if _, err := io.WriteString(conn, strings.Join(reqLines, "\r\n")); err != nil {
		return err
	}

	br := bufio.NewReaderSize(conn, 64*1024)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodGet})
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		return fmt.Errorf("websocket handshake failed: %s", resp.Status)
	}

	if w.onState != nil {
		w.onState(true)
	}

	var fragBuf []byte
	for {
		fin, opcode, payload, err := readWSFrame(br)
		if err != nil {
			return err
		}
		switch opcode {
		case 0x0:
			fragBuf = append(fragBuf, payload...)
			if fin {
				if w.onEvent != nil {
					w.onEvent(WSEvent{
						ReceivedAt: time.Now().UnixMilli(),
						Payload:    string(fragBuf),
					})
				}
				fragBuf = fragBuf[:0]
			}
		case 0x1, 0x2:
			if fin {
				if w.onEvent != nil {
					w.onEvent(WSEvent{
						ReceivedAt: time.Now().UnixMilli(),
						Payload:    string(payload),
					})
				}
			} else {
				fragBuf = append(fragBuf[:0], payload...)
			}
		case 0x8:
			_ = writeMaskedFrame(conn, 0x8, nil)
			return io.EOF
		case 0x9:
			_ = writeMaskedFrame(conn, 0xA, payload)
		case 0xA:
		}
	}
}

func readWSFrame(r *bufio.Reader) (fin bool, opcode byte, payload []byte, err error) {
	var hdr [2]byte
	if _, err = io.ReadFull(r, hdr[:]); err != nil {
		return false, 0, nil, err
	}
	fin = (hdr[0] & 0x80) != 0
	opcode = hdr[0] & 0x0F
	masked := (hdr[1] & 0x80) != 0
	length := uint64(hdr[1] & 0x7F)

	switch length {
	case 126:
		var ext [2]byte
		if _, err = io.ReadFull(r, ext[:]); err != nil {
			return false, 0, nil, err
		}
		length = uint64(binary.BigEndian.Uint16(ext[:]))
	case 127:
		var ext [8]byte
		if _, err = io.ReadFull(r, ext[:]); err != nil {
			return false, 0, nil, err
		}
		length = binary.BigEndian.Uint64(ext[:])
	}

	if length > 8*1024*1024 {
		return false, 0, nil, fmt.Errorf("websocket frame too large: %d", length)
	}

	var maskKey [4]byte
	if masked {
		if _, err = io.ReadFull(r, maskKey[:]); err != nil {
			return false, 0, nil, err
		}
	}

	payload = make([]byte, length)
	if length > 0 {
		if _, err = io.ReadFull(r, payload); err != nil {
			return false, 0, nil, err
		}
		if masked {
			for i := range payload {
				payload[i] ^= maskKey[i%4]
			}
		}
	}
	return fin, opcode, payload, nil
}

func writeMaskedFrame(w io.Writer, opcode byte, payload []byte) error {
	var maskKey [4]byte
	_, _ = rand.Read(maskKey[:])

	header := make([]byte, 0, 14)
	header = append(header, 0x80|opcode)
	n := len(payload)
	switch {
	case n < 126:
		header = append(header, 0x80|byte(n))
	case n <= 65535:
		header = append(header, 0x80|126, byte(n>>8), byte(n))
	default:
		var ext [8]byte
		binary.BigEndian.PutUint64(ext[:], uint64(n))
		header = append(header, 0x80|127)
		header = append(header, ext[:]...)
	}
	header = append(header, maskKey[:]...)

	masked := make([]byte, n)
	for i := 0; i < n; i++ {
		masked[i] = payload[i] ^ maskKey[i%4]
	}
	if _, err := w.Write(header); err != nil {
		return err
	}
	if n > 0 {
		if _, err := w.Write(masked); err != nil {
			return err
		}
	}
	return nil
}
