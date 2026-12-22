package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/foxglove/mcap/go/mcap"

	"mcap-time/internal/qcmedia"
)

type qcPrefetchRequest struct {
	Files     []string `json:"files"`
	Transcode string   `json:"transcode"`
}

// prefetchQCMedia 异步预热同时质检下一批左眼视频到内存缓存（仅允许本机同源调用）
func prefetchQCMedia(w http.ResponseWriter, r *http.Request) {
	if !isSameOriginLoopbackRequest(r) {
		writeJSON(w, http.StatusForbidden, errorResponse{Error: "仅允许本机页面发起预热请求"})
		return
	}
	var req qcPrefetchRequest
	if r.Body != nil {
		_ = json.NewDecoder(io.LimitReader(r.Body, 16<<10)).Decode(&req)
	}
	const maxPrefetchBatch = 4
	items := make([]qcmedia.PrefetchItem, 0, maxPrefetchBatch)
	transcode := strings.ToLower(strings.TrimSpace(req.Transcode))
	for _, rawPath := range req.Files {
		fp := strings.TrimSpace(rawPath)
		if fp == "" {
			continue
		}
		items = append(items, qcmedia.PrefetchItem{
			FilePath:  fp,
			Topic:     "auto",
			Transcode: transcode,
		})
		if len(items) >= maxPrefetchBatch {
			break
		}
	}
	globalQCMedia.Prefetch(items, prefetchSingleMCAP)
	writeJSON(w, http.StatusAccepted, struct {
		Accepted int `json:"accepted"`
	}{Accepted: len(items)})
}

// cancelQCPrefetch 取消当前排队的后台视频预热；携带 all=1 时同时取消在途前台读盘以止损 SSD I/O
func cancelQCPrefetch(w http.ResponseWriter, r *http.Request) {
	if !isSameOriginLoopbackRequest(r) {
		writeJSON(w, http.StatusForbidden, errorResponse{Error: "仅允许本机页面取消预热"})
		return
	}
	allFlag := strings.TrimSpace(r.URL.Query().Get("all"))
	if allFlag == "1" || strings.EqualFold(allFlag, "true") {
		globalQCMedia.CancelAllInflight()
	} else {
		globalQCMedia.CancelPrefetch()
	}
	writeJSON(w, http.StatusOK, struct {
		Cancelled bool `json:"cancelled"`
	}{Cancelled: true})
}

func prefetchSingleMCAP(ctx context.Context, item qcmedia.PrefetchItem) error {
	info, err := statValidatedMCAP(item.FilePath)
	if err != nil {
		return err
	}
	autoProbeKey := qcmedia.ProbeKey{
		FilePath:     item.FilePath,
		ModNano:      info.ModTime().UnixNano(),
		FileSize:     info.Size(),
		RequestTopic: "auto",
	}

	resolvedTopic := ""
	if meta, ok := globalQCMedia.GetProbe(autoProbeKey); ok && meta.Topic != "" {
		if meta.Mode != "mp4" {
			return nil
		}
		resolvedTopic = meta.Topic
		targetTranscode := ""
		if meta.Codec == "h265" && item.Transcode == "h264" && meta.FFmpegAvailable {
			targetTranscode = "h264"
		}
		if _, _, hit := globalQCMedia.GetMP4(qcmedia.MP4Key{
			FilePath:  item.FilePath,
			ModNano:   info.ModTime().UnixNano(),
			FileSize:  info.Size(),
			Topic:     resolvedTopic,
			Transcode: targetTranscode,
		}); hit {
			return nil
		}
	}

	// 仅读取 MCAP 尾部 Summary 快速定位左眼 Topic，并复用同一文件句柄进入 DoMP4 单飞避免二次开盘
	var openedFile *os.File
	var openedReader *mcap.Reader
	if resolvedTopic == "" {
		f, _, reader, topic, openErr := openValidatedMCAPReader(item.FilePath, "auto")
		if openErr != nil {
			return openErr
		}
		resolvedTopic = topic
		openedFile = f
		openedReader = reader
	}
	defer func() {
		if openedReader != nil {
			openedReader.Close()
		}
		if openedFile != nil {
			_ = openedFile.Close()
		}
	}()

	// 将完整的 MCAP 数据块读取与封装放入 DoMP4 单飞中，避免预热与前台切批并发重复读盘
	rawKey := qcmedia.MP4Key{
		FilePath:  item.FilePath,
		ModNano:   info.ModTime().UnixNano(),
		FileSize:  info.Size(),
		Topic:     resolvedTopic,
		Transcode: "",
	}
	_, _, err = globalQCMedia.DoMP4Prefetch(ctx, rawKey, func(buildCtx context.Context) ([]byte, time.Time, error) {
		f := openedFile
		r := openedReader
		openedFile = nil
		openedReader = nil
		return extractOrTranscodeMP4WithReader(buildCtx, item.FilePath, info, resolvedTopic, "", f, r)
	})
	if err != nil {
		if errors.Is(err, errNotMP4Stream) {
			return nil
		}
		return err
	}

	// 同步写入 auto 键的探测缓存，确保前台 /api/video/probe?topic=auto 零磁盘命中
	exactProbeKey := autoProbeKey
	exactProbeKey.RequestTopic = resolvedTopic
	if meta, ok := globalQCMedia.GetProbe(exactProbeKey); ok {
		globalQCMedia.PutProbe(autoProbeKey, meta)
		// 若浏览器不支持 H.265 且本机有 ffmpeg，复用已缓存的原始 MP4 零读盘预热 H.264 转码版本
		if meta.Codec == "h265" && item.Transcode == "h264" && meta.FFmpegAvailable {
			h264Key := rawKey
			h264Key.Transcode = "h264"
			_, _, _ = globalQCMedia.DoMP4Prefetch(ctx, h264Key, func(buildCtx context.Context) ([]byte, time.Time, error) {
				return extractOrTranscodeMP4(buildCtx, item.FilePath, info, resolvedTopic, "h264")
			})
		}
	}
	return nil
}
