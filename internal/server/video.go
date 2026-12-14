package server

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/foxglove/mcap/go/mcap"
)

const maxVideoFrameBytes = 32 << 20

func registerVideoPlayback(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/video/play", streamMCAPVideo)
}

func streamMCAPVideo(w http.ResponseWriter, r *http.Request) {
	filePath := strings.TrimSpace(r.URL.Query().Get("file"))
	topic := strings.TrimSpace(r.URL.Query().Get("topic"))
	if filePath == "" || topic == "" {
		http.Error(w, "缺少 MCAP 文件或视频 Topic", http.StatusBadRequest)
		return
	}
	if !strings.EqualFold(filepath.Ext(filePath), ".mcap") {
		http.Error(w, "仅支持播放 .mcap 文件", http.StatusBadRequest)
		return
	}
	info, err := os.Stat(filePath)
	if err != nil || !info.Mode().IsRegular() {
		http.Error(w, "MCAP 文件不存在或不可访问", http.StatusNotFound)
		return
	}
	f, err := os.Open(filePath)
	if err != nil {
		http.Error(w, "打开 MCAP 文件失败: "+err.Error(), http.StatusBadRequest)
		return
	}
	defer f.Close()

	reader, err := mcap.NewReader(f)
	if err != nil {
		http.Error(w, "读取 MCAP 失败: "+err.Error(), http.StatusBadRequest)
		return
	}
	defer reader.Close()

	messages, err := reader.Messages(mcap.WithTopics([]string{topic}), mcap.UsingIndex(false))
	if err != nil {
		http.Error(w, "初始化视频消息读取失败: "+err.Error(), http.StatusBadRequest)
		return
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "当前 HTTP 服务不支持视频流", http.StatusInternalServerError)
		return
	}
	boundary := "mcapframe"
	w.Header().Set("Content-Type", "multipart/x-mixed-replace; boundary="+boundary)
	w.Header().Set("Cache-Control", "no-store, no-cache, must-revalidate")
	w.Header().Set("X-Accel-Buffering", "no")

	var msg mcap.Message
	var previousTime uint64
	for {
		_, channel, next, nextErr := messages.NextInto(&msg)
		if errors.Is(nextErr, io.EOF) {
			return
		}
		if nextErr != nil {
			return
		}
		if channel == nil || next == nil || channel.Topic != topic {
			continue
		}
		frame, mimeType, err := decodeROSCompressedImage(next.Data, channel.MessageEncoding == "cdr")
		if err != nil {
			continue
		}
		if len(frame) == 0 || len(frame) > maxVideoFrameBytes {
			continue
		}
		if previousTime > 0 && next.LogTime > previousTime {
			delay := time.Duration(next.LogTime-previousTime)
			if delay > 2*time.Second {
				delay = 2 * time.Second
			}
			timer := time.NewTimer(delay)
			select {
			case <-r.Context().Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
		previousTime = next.LogTime
		if _, err := fmt.Fprintf(w, "--%s\r\nContent-Type: %s\r\nContent-Length: %d\r\n\r\n", boundary, mimeType, len(frame)); err != nil {
			return
		}
		if _, err := w.Write(frame); err != nil {
			return
		}
		if _, err := io.WriteString(w, "\r\n"); err != nil {
			return
		}
		flusher.Flush()
		select {
		case <-r.Context().Done():
			return
		default:
		}
	}
}

// decodeROSCompressedImage extracts the encoded image bytes from a ROS 2
// sensor_msgs/msg/CompressedImage serialized message.
func decodeROSCompressedImage(data []byte, cdr bool) ([]byte, string, error) {
	offset := 0
	if cdr {
		// ROS 2 CDR encapsulation header (4 bytes), followed by aligned fields.
		if len(data) < 4 {
			return nil, "", errors.New("CDR encapsulation header 缺失")
		}
		offset = 4
	} else {
		// ROS 1 sensor_msgs/CompressedImage begins with Header.seq.
		offset = 4
	}
	readString := func() (string, error) {
		if len(data)-offset < 4 {
			return "", errors.New("CompressedImage 字符串长度字段缺失")
		}
		n := uint64(binary.LittleEndian.Uint32(data[offset : offset+4]))
		offset += 4
		if n == 0 || n > uint64(len(data)-offset) {
			return "", errors.New("CompressedImage 字符串长度非法")
		}
		value := string(data[offset : offset+int(n)])
		offset += int(n)
		value = strings.TrimRight(value, "\x00")
		if cdr {
			offset = (offset + 3) &^ 3
		}
		return value, nil
	}

	// Header: ROS 2 has stamp + frame_id; ROS 1 also has seq (handled above).
	if len(data)-offset < 8 {
		return nil, "", errors.New("CompressedImage Header 时间戳缺失")
	}
	offset += 8
	if _, err := readString(); err != nil {
		return nil, "", fmt.Errorf("解析 frame_id 失败: %w", err)
	}
	format, err := readString()
	if err != nil {
		return nil, "", fmt.Errorf("解析 format 失败: %w", err)
	}
	if len(data)-offset < 4 {
		return nil, "", errors.New("CompressedImage data 字段缺失")
	}
	imageLen := uint64(binary.LittleEndian.Uint32(data[offset : offset+4]))
	offset += 4
	if imageLen == 0 || imageLen > uint64(len(data)-offset) || imageLen > maxVideoFrameBytes {
		return nil, "", errors.New("CompressedImage 图像数据长度非法")
	}
	image := data[offset : offset+int(imageLen)]
	format = strings.ToLower(format)
	mimeType := ""
	switch {
	case strings.Contains(format, "jpeg"), strings.Contains(format, "jpg"):
		mimeType = "image/jpeg"
	case strings.Contains(format, "png"):
		mimeType = "image/png"
	default:
		return nil, "", fmt.Errorf("暂不支持图像编码格式: %s", format)
	}
	return image, mimeType, nil
}
