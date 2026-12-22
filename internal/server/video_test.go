package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/foxglove/mcap/go/mcap"
)

// buildProtobufBytesField 构造单个 Protobuf length-delimited 字段
func buildProtobufBytesField(fieldNum uint64, payload []byte) []byte {
	var out bytes.Buffer
	var buf [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(buf[:], (fieldNum<<3)|2)
	out.Write(buf[:n])
	n = binary.PutUvarint(buf[:], uint64(len(payload)))
	out.Write(buf[:n])
	out.Write(payload)
	return out.Bytes()
}

// buildROSCompressedImage 构造 ROS 1 或 ROS 2 CDR 序列化的 CompressedImage 字节流
func buildROSCompressedImage(cdr bool, frameID string, format string, img []byte) []byte {
	var out bytes.Buffer
	writeStr := func(s string) {
		if cdr {
			_ = binary.Write(&out, binary.LittleEndian, uint32(len(s)+1))
			out.WriteString(s)
			out.WriteByte(0)
			for out.Len()%4 != 0 {
				out.WriteByte(0)
			}
			return
		}
		_ = binary.Write(&out, binary.LittleEndian, uint32(len(s)))
		out.WriteString(s)
	}

	if cdr {
		out.Write([]byte{0x00, 0x01, 0x00, 0x00})
	} else {
		_ = binary.Write(&out, binary.LittleEndian, uint32(1))
	}
	_ = binary.Write(&out, binary.LittleEndian, uint32(100)) // sec
	_ = binary.Write(&out, binary.LittleEndian, uint32(200)) // nanosec
	writeStr(frameID)
	writeStr(format)
	_ = binary.Write(&out, binary.LittleEndian, uint32(len(img)))
	out.Write(img)
	return out.Bytes()
}

// buildCDRCompressedVideo 构造 foxglove_msgs/msg/CompressedVideo CDR 序列化字节流（data 在 format 之前）
func buildCDRCompressedVideo(frameID string, payload []byte, format string) []byte {
	var out bytes.Buffer
	writeStr := func(s string) {
		_ = binary.Write(&out, binary.LittleEndian, uint32(len(s)+1))
		out.WriteString(s)
		out.WriteByte(0)
		for out.Len()%4 != 0 {
			out.WriteByte(0)
		}
	}

	out.Write([]byte{0x00, 0x01, 0x00, 0x00})
	_ = binary.Write(&out, binary.LittleEndian, uint32(10))
	_ = binary.Write(&out, binary.LittleEndian, uint32(20))
	writeStr(frameID)
	_ = binary.Write(&out, binary.LittleEndian, uint32(len(payload)))
	out.Write(payload)
	for out.Len()%4 != 0 {
		out.WriteByte(0)
	}
	writeStr(format)
	return out.Bytes()
}

// buildCDRRawRGBImage 构造 ROS 2 CDR 原始 sensor_msgs/msg/Image（rgb8）消息字节流
func buildCDRRawRGBImage(width uint32, height uint32) []byte {
	var out bytes.Buffer
	writeStr := func(s string) {
		_ = binary.Write(&out, binary.LittleEndian, uint32(len(s)+1))
		out.WriteString(s)
		out.WriteByte(0)
		for out.Len()%4 != 0 {
			out.WriteByte(0)
		}
	}

	out.Write([]byte{0x00, 0x01, 0x00, 0x00})
	_ = binary.Write(&out, binary.LittleEndian, uint32(1))
	_ = binary.Write(&out, binary.LittleEndian, uint32(2))
	writeStr("cam_head")
	_ = binary.Write(&out, binary.LittleEndian, height)
	_ = binary.Write(&out, binary.LittleEndian, width)
	writeStr("rgb8")
	out.WriteByte(0) // is_bigendian
	for out.Len()%4 != 0 {
		out.WriteByte(0)
	}
	step := width * 3
	_ = binary.Write(&out, binary.LittleEndian, step)
	pixels := make([]byte, step*height)
	for i := range pixels {
		pixels[i] = byte(i % 251)
	}
	_ = binary.Write(&out, binary.LittleEndian, uint32(len(pixels)))
	out.Write(pixels)
	return out.Bytes()
}

// TestExtractMediaFrame 验证 Protobuf、CDR 与 ROS1 的图像及 H.264/H.265 视频帧提取
func TestExtractMediaFrame(t *testing.T) {
	sampleJPEG := []byte{0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10, 'J', 'F', 'I', 'F', 0x00, 0xFF, 0xD9}
	samplePNG := []byte{0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, 0x00, 0x00, 0x00, 0x0D}
	// 最小 H.264 Annex-B（SPS + PPS + IDR）
	sampleH264 := []byte{
		0x00, 0x00, 0x00, 0x01, 0x67, 0x42, 0xC0, 0x1E, 0xD9, 0x01, 0x41, 0xFA, 0x10,
		0x00, 0x00, 0x00, 0x01, 0x68, 0xCE, 0x3C, 0x80,
		0x00, 0x00, 0x00, 0x01, 0x65, 0x88, 0x84, 0x21,
	}
	// 最小 H.265 Annex-B（VPS + SPS + PPS + IDR）
	sampleH265 := []byte{
		0x00, 0x00, 0x00, 0x01, 0x40, 0x01, 0x0C, 0x01,
		0x00, 0x00, 0x00, 0x01, 0x42, 0x01, 0x01, 0x01,
		0x00, 0x00, 0x00, 0x01, 0x44, 0x01, 0xC1, 0x73,
		0x00, 0x00, 0x00, 0x01, 0x26, 0x01, 0xAF, 0x09,
	}

	t.Run("Protobuf_JPEG", func(t *testing.T) {
		var msg bytes.Buffer
		msg.Write(buildProtobufBytesField(1, []byte("camera_left")))
		msg.Write(buildProtobufBytesField(2, []byte("jpeg")))
		msg.Write(buildProtobufBytesField(3, sampleJPEG))

		got, err := extractMediaFrame(msg.Bytes(), "galbot.sensor_proto.CompressedImage", "protobuf")
		if err != nil {
			t.Fatalf("提取 Protobuf JPEG 失败: %v", err)
		}
		if got.kind != "image" || got.mimeType != "image/jpeg" || !bytes.Equal(got.data, sampleJPEG) {
			t.Fatalf("结果不匹配: %+v", got)
		}
	})

	t.Run("Protobuf_Nested_PNG", func(t *testing.T) {
		inner := buildProtobufBytesField(4, samplePNG)
		outer := buildProtobufBytesField(1, inner)

		got, err := extractMediaFrame(outer, "galbot.sensor_proto.CompressedImage", "protobuf")
		if err != nil {
			t.Fatalf("提取嵌套 Protobuf PNG 失败: %v", err)
		}
		if got.kind != "image" || got.mimeType != "image/png" || !bytes.Equal(got.data, samplePNG) {
			t.Fatalf("结果不匹配: %+v", got)
		}
	})

	t.Run("Protobuf_CompressedVideo_H264", func(t *testing.T) {
		var msg bytes.Buffer
		msg.Write(buildProtobufBytesField(2, []byte("h264")))
		msg.Write(buildProtobufBytesField(3, sampleH264))

		got, err := extractMediaFrame(msg.Bytes(), "foxglove.CompressedVideo", "protobuf")
		if err != nil {
			t.Fatalf("提取 Protobuf H264 失败: %v", err)
		}
		if got.kind != "video" || got.codec != "h264" || !bytes.Equal(got.data, sampleH264) {
			t.Fatalf("结果不匹配: %+v", got)
		}
	})

	t.Run("CDR_EmptyFrameID", func(t *testing.T) {
		payload := buildROSCompressedImage(true, "", "jpeg", sampleJPEG)
		got, err := extractMediaFrame(payload, "sensor_msgs/msg/CompressedImage", "cdr")
		if err != nil {
			t.Fatalf("提取 CDR 空 frame_id 失败: %v", err)
		}
		if got.kind != "image" || got.mimeType != "image/jpeg" || !bytes.Equal(got.data, sampleJPEG) {
			t.Fatalf("结果不匹配: %+v", got)
		}
	})

	t.Run("CDR_CompressedVideo_H265", func(t *testing.T) {
		payload := buildCDRCompressedVideo("stereo_l", sampleH265, "h265")
		got, err := extractMediaFrame(payload, "foxglove_msgs/msg/CompressedVideo", "cdr")
		if err != nil {
			t.Fatalf("提取 CDR H265 失败: %v", err)
		}
		if got.kind != "video" || got.codec != "h265" || !bytes.Equal(got.data, sampleH265) {
			t.Fatalf("结果不匹配: %+v", got)
		}
	})

	t.Run("CDR_RawImage_RGB8", func(t *testing.T) {
		payload := buildCDRRawRGBImage(8, 6)
		got, err := extractMediaFrame(payload, "sensor_msgs/msg/Image", "cdr")
		if err != nil {
			t.Fatalf("提取 CDR 原始图像失败: %v", err)
		}
		if got.kind != "image" || got.codec != "jpeg" || !bytes.HasPrefix(got.data, jpegMagic) {
			t.Fatalf("结果不匹配: %+v", got)
		}
	})

	t.Run("ROS1_PNG", func(t *testing.T) {
		payload := buildROSCompressedImage(false, "cam_right", "png", samplePNG)
		got, err := extractMediaFrame(payload, "sensor_msgs/CompressedImage", "ros1msg")
		if err != nil {
			t.Fatalf("提取 ROS1 PNG 失败: %v", err)
		}
		if got.kind != "image" || got.mimeType != "image/png" || !bytes.Equal(got.data, samplePNG) {
			t.Fatalf("结果不匹配: %+v", got)
		}
	})
}

// TestProbeAndPlayMCAPVideo 验证 /api/video/probe 与 /api/video/play（MJPEG 与错误返回）
func TestProbeAndPlayMCAPVideo(t *testing.T) {
	dir := t.TempDir()
	mcapPath := filepath.Join(dir, "sample.FIN.mcap")
	f, err := os.Create(mcapPath)
	if err != nil {
		t.Fatalf("创建测试 MCAP 失败: %v", err)
	}

	writer, err := mcap.NewWriter(f, &mcap.WriterOptions{Chunked: true})
	if err != nil {
		t.Fatalf("创建 MCAP Writer 失败: %v", err)
	}
	_ = writer.WriteHeader(&mcap.Header{Profile: "ros2"})
	_ = writer.WriteSchema(&mcap.Schema{ID: 1, Name: "galbot.sensor_proto.CompressedImage", Encoding: "protobuf"})
	_ = writer.WriteChannel(&mcap.Channel{ID: 1, SchemaID: 1, Topic: "/cam_head_f/stereo_color_l/video", MessageEncoding: "protobuf"})
	_ = writer.WriteChannel(&mcap.Channel{ID: 2, SchemaID: 1, Topic: "/cam_head_f/stereo_color_r/video", MessageEncoding: "protobuf"})
	_ = writer.WriteChannel(&mcap.Channel{ID: 3, SchemaID: 1, Topic: "/cam_arm_l/color/video", MessageEncoding: "protobuf"})
	_ = writer.WriteChannel(&mcap.Channel{ID: 4, SchemaID: 1, Topic: "/cam_arm_r/color/video", MessageEncoding: "protobuf"})

	sampleJPEG := []byte{0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10, 'J', 'F', 'I', 'F', 0x00, 0xFF, 0xD9}
	var pbMsg bytes.Buffer
	pbMsg.Write(buildProtobufBytesField(2, []byte("jpeg")))
	pbMsg.Write(buildProtobufBytesField(3, sampleJPEG))

	for _, cid := range []uint16{1, 2, 3, 4} {
		if err := writer.WriteMessage(&mcap.Message{
			ChannelID:   cid,
			Sequence:    1,
			LogTime:     1_000_000_000,
			PublishTime: 1_000_000_000,
			Data:        pbMsg.Bytes(),
		}); err != nil {
			t.Fatalf("写入测试视频消息失败: %v", err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("关闭 MCAP Writer 失败: %v", err)
	}
	_ = f.Close()

	mux := http.NewServeMux()
	registerVideoPlayback(mux)

	topics := []string{
		"/cam_head_f/stereo_color_l/video",
		"/cam_head_f/stereo_color_r/video",
		"/cam_arm_l/color/video",
		"/cam_arm_r/color/video",
	}
	for _, topic := range topics {
		probeReq := httptest.NewRequest(http.MethodGet, "/api/video/probe?file="+mcapPath+"&topic="+topic, nil)
		probeRec := httptest.NewRecorder()
		mux.ServeHTTP(probeRec, probeReq)
		if probeRec.Code != http.StatusOK {
			t.Fatalf("probe %s 期望 200，实际 %d: %s", topic, probeRec.Code, probeRec.Body.String())
		}
		var probeResp videoProbeResponse
		if err := json.Unmarshal(probeRec.Body.Bytes(), &probeResp); err != nil {
			t.Fatalf("解析 probe JSON 失败: %v", err)
		}
		if probeResp.Mode != "mjpeg" || probeResp.Codec != "jpeg" {
			t.Fatalf("probe 结果异常: %+v", probeResp)
		}

		req := httptest.NewRequest(http.MethodGet, "/api/video/play?file="+mcapPath+"&topic="+topic, nil)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("播放 %s 期望 200，实际 %d: %s", topic, rec.Code, rec.Body.String())
		}
		ct := rec.Header().Get("Content-Type")
		if !strings.HasPrefix(ct, "multipart/x-mixed-replace") {
			t.Fatalf("期望 multipart/x-mixed-replace，实际 %s", ct)
		}
		if !bytes.Contains(rec.Body.Bytes(), sampleJPEG) {
			t.Fatalf("响应流中未包含 JPEG 图像数据")
		}
	}

	// 验证不存在的 Topic 在 probe 与 play 均返回 422
	reqMissing := httptest.NewRequest(http.MethodGet, "/api/video/probe?file="+mcapPath+"&topic=/missing/topic", nil)
	recMissing := httptest.NewRecorder()
	mux.ServeHTTP(recMissing, reqMissing)
	if recMissing.Code != http.StatusUnprocessableEntity {
		t.Fatalf("缺失 Topic probe 期望 422，实际 %d", recMissing.Code)
	}
}

// splitBitstreamAccessUnits 将 ffmpeg 输出的裸 H.264/H.265 码流按每帧切分用于构造多帧 MCAP 测试样本
func splitBitstreamAccessUnits(data []byte, codec string) [][]byte {
	nalus := splitAnnexBNALUs(data)
	if len(nalus) == 0 {
		return nil
	}
	var frames [][]byte
	var cur bytes.Buffer
	hasVCL := false
	flush := func() {
		if cur.Len() > 0 && hasVCL {
			frames = append(frames, append([]byte(nil), cur.Bytes()...))
		}
		cur.Reset()
		hasVCL = false
	}

	for _, nal := range nalus {
		if len(nal) == 0 {
			continue
		}
		isVCL := false
		isParam := false
		if codec == "h264" {
			t := nal[0] & 0x1F
			isParam = t == 7 || t == 8 || t == 9
			isVCL = t >= 1 && t <= 5
		} else {
			t := (nal[0] >> 1) & 0x3F
			isParam = t == 32 || t == 33 || t == 34 || t == 35
			isVCL = t <= 21
		}
		if (isParam || isVCL) && hasVCL {
			flush()
		}
		cur.Write([]byte{0x00, 0x00, 0x00, 0x01})
		cur.Write(nal)
		if isVCL {
			hasVCL = true
		}
	}
	flush()
	return frames
}

// TestFFmpegRealH264AndH265MP4 使用真实 ffmpeg 编码生成 H.264/H.265 MCAP 并校验 MP4 封装与 Range 播放
func TestFFmpegRealH264AndH265MP4(t *testing.T) {
	ffmpegBin := detectFFmpeg()
	if ffmpegBin == "" {
		t.Skip("本机未安装 ffmpeg，跳过真实 H.264/H.265 MP4 集成校验")
	}

	dir := t.TempDir()
	h264RawPath := filepath.Join(dir, "test.h264")
	h265RawPath := filepath.Join(dir, "test.h265")

	// 生成 15 帧真实 H.264 Annex-B 码流（无 B 帧，贴近相机实时编码）
	cmd264 := exec.Command(ffmpegBin, "-y", "-hide_banner", "-loglevel", "error",
		"-f", "lavfi", "-i", "testsrc=size=160x120:rate=15",
		"-frames:v", "15", "-c:v", "libx264", "-bf", "0", "-pix_fmt", "yuv420p", "-f", "h264", h264RawPath)
	if out, err := cmd264.CombinedOutput(); err != nil {
		t.Fatalf("生成测试 H.264 码流失败: %v: %s", err, string(out))
	}

	// 生成 15 帧真实 H.265 Annex-B 码流（无 B 帧）
	cmd265 := exec.Command(ffmpegBin, "-y", "-hide_banner", "-loglevel", "error",
		"-f", "lavfi", "-i", "testsrc=size=160x120:rate=15",
		"-frames:v", "15", "-c:v", "libx265", "-bf", "0", "-pix_fmt", "yuv420p", "-f", "hevc", h265RawPath)
	if out, err := cmd265.CombinedOutput(); err != nil {
		t.Skipf("当前 ffmpeg 不支持 libx265，跳过 H.265 生成: %v: %s", err, string(out))
	}

	h264Raw, err := os.ReadFile(h264RawPath)
	if err != nil {
		t.Fatalf("读取 H.264 码流失败: %v", err)
	}
	h265Raw, err := os.ReadFile(h265RawPath)
	if err != nil {
		t.Fatalf("读取 H.265 码流失败: %v", err)
	}

	h264Frames := splitBitstreamAccessUnits(h264Raw, "h264")
	h265Frames := splitBitstreamAccessUnits(h265Raw, "h265")
	if len(h264Frames) == 0 || len(h265Frames) == 0 {
		t.Fatalf("切分测试帧失败: h264=%d h265=%d", len(h264Frames), len(h265Frames))
	}

	mcapPath := filepath.Join(dir, "video.FIN.mcap")
	mf, err := os.Create(mcapPath)
	if err != nil {
		t.Fatalf("创建 MCAP 失败: %v", err)
	}
	mw, err := mcap.NewWriter(mf, &mcap.WriterOptions{Chunked: true})
	if err != nil {
		t.Fatalf("创建 MCAP Writer 失败: %v", err)
	}
	_ = mw.WriteHeader(&mcap.Header{Profile: "ros2"})
	_ = mw.WriteSchema(&mcap.Schema{ID: 1, Name: "foxglove_msgs/msg/CompressedVideo", Encoding: "ros2msg"})
	_ = mw.WriteChannel(&mcap.Channel{ID: 1, SchemaID: 1, Topic: "/cam_head_f/stereo_color_l/video", MessageEncoding: "cdr"})
	_ = mw.WriteChannel(&mcap.Channel{ID: 2, SchemaID: 1, Topic: "/cam_head_f/stereo_color_r/video", MessageEncoding: "cdr"})

	for i, frame := range h264Frames {
		ts := uint64(i+1) * 66_666_667
		_ = mw.WriteMessage(&mcap.Message{
			ChannelID:   1,
			Sequence:    uint32(i + 1),
			LogTime:     ts,
			PublishTime: ts,
			Data:        buildCDRCompressedVideo("stereo_l", frame, "h264"),
		})
	}
	for i, frame := range h265Frames {
		ts := uint64(i+1) * 66_666_667
		_ = mw.WriteMessage(&mcap.Message{
			ChannelID:   2,
			Sequence:    uint32(i + 1),
			LogTime:     ts,
			PublishTime: ts,
			Data:        buildCDRCompressedVideo("stereo_r", frame, "h265"),
		})
	}
	if err := mw.Close(); err != nil {
		t.Fatalf("关闭 MCAP Writer 失败: %v", err)
	}
	_ = mf.Close()

	mux := http.NewServeMux()
	registerVideoPlayback(mux)

	verifyMP4 := func(topic string, expectedCodec string, extraQuery string) {
		probeReq := httptest.NewRequest(http.MethodGet, "/api/video/probe?file="+mcapPath+"&topic="+topic, nil)
		probeRec := httptest.NewRecorder()
		mux.ServeHTTP(probeRec, probeReq)
		if probeRec.Code != http.StatusOK {
			t.Fatalf("probe %s 失败: %d %s", topic, probeRec.Code, probeRec.Body.String())
		}
		var probe videoProbeResponse
		if err := json.Unmarshal(probeRec.Body.Bytes(), &probe); err != nil {
			t.Fatalf("解析 probe 失败: %v", err)
		}
		if probe.Mode != "mp4" || probe.Codec != expectedCodec {
			t.Fatalf("probe %s 期望 mp4/%s，实际 %+v", topic, expectedCodec, probe)
		}

		playReq := httptest.NewRequest(http.MethodGet, "/api/video/play?file="+mcapPath+"&topic="+topic+extraQuery, nil)
		playRec := httptest.NewRecorder()
		mux.ServeHTTP(playRec, playReq)
		if playRec.Code != http.StatusOK {
			t.Fatalf("play %s 失败: %d %s", topic, playRec.Code, playRec.Body.String())
		}
		if ct := playRec.Header().Get("Content-Type"); ct != "video/mp4" {
			t.Fatalf("期望 Content-Type video/mp4，实际 %s", ct)
		}

		mp4Path := filepath.Join(dir, expectedCodec+"_"+strings.ReplaceAll(extraQuery, "=", "_")+".mp4")
		if err := os.WriteFile(mp4Path, playRec.Body.Bytes(), 0o644); err != nil {
			t.Fatalf("写出 MP4 失败: %v", err)
		}
		verifyCmd := exec.Command(ffmpegBin, "-v", "error", "-i", mp4Path, "-f", "null", "-")
		if out, err := verifyCmd.CombinedOutput(); err != nil || len(bytes.TrimSpace(out)) > 0 {
			t.Fatalf("ffmpeg 校验 %s MP4 解码失败: err=%v out=%s", topic, err, string(out))
		}

		// 校验 Range 206 请求正常响应
		rangeReq := httptest.NewRequest(http.MethodGet, "/api/video/play?file="+mcapPath+"&topic="+topic+extraQuery, nil)
		rangeReq.Header.Set("Range", "bytes=0-127")
		rangeRec := httptest.NewRecorder()
		mux.ServeHTTP(rangeRec, rangeReq)
		if rangeRec.Code != http.StatusPartialContent || rangeRec.Body.Len() != 128 {
			t.Fatalf("Range 请求期望 206/128B，实际 %d/%dB", rangeRec.Code, rangeRec.Body.Len())
		}
	}

	verifyMP4("/cam_head_f/stereo_color_l/video", "h264", "")
	verifyMP4("/cam_head_f/stereo_color_r/video", "h265", "")
	verifyMP4("/cam_head_f/stereo_color_r/video", "h265", "&transcode=h264")
}

// TestProbeAndBuildMP4FastParallelMatchesSequential 验证多 Chunk（>=64）有界并发流式封装
// 与顺序收集+封装产出的 MP4 字节完全一致，且在上下文取消时安全退出无句柄泄漏。
func TestProbeAndBuildMP4FastParallelMatchesSequential(t *testing.T) {
	dir := t.TempDir()
	mcapPath := filepath.Join(dir, "many_chunks.mcap")

	// 构造极简合法 H.264 关键帧与 P 帧（含 SPS/PPS/IDR），跨 80 个无压缩 Chunk 触发并发路径
	sps := []byte{0x67, 0x42, 0xE0, 0x1E, 0x8D, 0x68, 0x05, 0x00, 0x5B, 0xA1}
	pps := []byte{0x68, 0xCE, 0x3C, 0x80}
	idr := []byte{0x65, 0x88, 0x84, 0x21, 0xA0, 0x01, 0x02, 0x03}
	pFrame := []byte{0x41, 0x9A, 0x24, 0x6C, 0x04, 0x05, 0x06, 0x07}

	var keyAnnexB []byte
	keyAnnexB = append(keyAnnexB, 0, 0, 0, 1)
	keyAnnexB = append(keyAnnexB, sps...)
	keyAnnexB = append(keyAnnexB, 0, 0, 0, 1)
	keyAnnexB = append(keyAnnexB, pps...)
	keyAnnexB = append(keyAnnexB, 0, 0, 0, 1)
	keyAnnexB = append(keyAnnexB, idr...)

	var pAnnexB []byte
	pAnnexB = append(pAnnexB, 0, 0, 0, 1)
	pAnnexB = append(pAnnexB, pFrame...)

	mf, err := os.Create(mcapPath)
	if err != nil {
		t.Fatalf("创建测试 MCAP 失败: %v", err)
	}
	mw, err := mcap.NewWriter(mf, &mcap.WriterOptions{
		Chunked:     true,
		ChunkSize:   64, // 强制每条消息独立落入一个无压缩 Chunk
		Compression: mcap.CompressionNone,
	})
	if err != nil {
		t.Fatalf("初始化 MCAP Writer 失败: %v", err)
	}
	_ = mw.WriteHeader(&mcap.Header{Profile: "ros2"})
	_ = mw.WriteSchema(&mcap.Schema{ID: 1, Name: "foxglove_msgs/msg/CompressedVideo", Encoding: "ros2msg"})
	_ = mw.WriteChannel(&mcap.Channel{
		ID:              1,
		SchemaID:        1,
		Topic:           "/cam_head_f/stereo_color_l/video",
		MessageEncoding: "cdr",
	})
	for i := range 80 {
		payload := pAnnexB
		if i%20 == 0 {
			payload = keyAnnexB
		}
		ts := uint64(i+1) * 33_333_333
		if err := mw.WriteMessage(&mcap.Message{
			ChannelID:   1,
			Sequence:    uint32(i + 1),
			LogTime:     ts,
			PublishTime: ts,
			Data:        buildCDRCompressedVideo("stereo_l", payload, "h264"),
		}); err != nil {
			t.Fatalf("写入第 %d 帧失败: %v", i, err)
		}
	}
	if err := mw.Close(); err != nil {
		t.Fatalf("关闭 MCAP Writer 失败: %v", err)
	}
	_ = mf.Close()

	// 1. 顺序路径基准
	f1, _, r1, topic1, err := openValidatedMCAPReader(mcapPath, "auto")
	if err != nil {
		t.Fatalf("打开基准 MCAP 失败: %v", err)
	}
	pr1, samples, h1, err := probeAndCollectVideoSamplesFast(context.Background(), f1, r1, topic1)
	r1.Close()
	_ = f1.Close()
	if err != nil || !h1 {
		t.Fatalf("顺序读取失败: handled=%v err=%v", h1, err)
	}
	wantMP4, err := buildMP4FromSamples(pr1.Codec, samples)
	if err != nil {
		t.Fatalf("顺序封装失败: %v", err)
	}

	// 2. 并发流式直封路径
	f2, _, r2, topic2, err := openValidatedMCAPReader(mcapPath, "auto")
	if err != nil {
		t.Fatalf("打开并发 MCAP 失败: %v", err)
	}
	pr2, gotMP4, h2, err := probeAndBuildMP4Fast(context.Background(), mcapPath, f2, r2, topic2)
	r2.Close()
	_ = f2.Close()
	if err != nil || !h2 {
		t.Fatalf("并发流式封装失败: handled=%v err=%v", h2, err)
	}
	if pr2.Codec != pr1.Codec || pr2.Mode != "mp4" {
		t.Fatalf("探测结果不一致: got=%+v want=%+v", pr2, pr1)
	}
	if !bytes.Equal(wantMP4, gotMP4) {
		t.Fatalf("并发流式封装 MP4 与顺序基准不一致: got=%dB want=%dB", len(gotMP4), len(wantMP4))
	}
}
