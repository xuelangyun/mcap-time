package scanner

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"mcap-time/internal/mcap"
)

// writeSyntheticMcap 在单元测试中构造带视频 topic 的合法 MCAP 文件
func writeSyntheticMcap(t *testing.T, path string, topic string, startNS uint64, endNS uint64, frames uint64) {
	t.Helper()
	var buf bytes.Buffer
	mcapMagic := []byte{0x89, 'M', 'C', 'A', 'P', '0', '\r', '\n'}
	buf.Write(mcapMagic)

	appendRec := func(op byte, body []byte) {
		buf.WriteByte(op)
		var lb [8]byte
		binary.LittleEndian.PutUint64(lb[:], uint64(len(body)))
		buf.Write(lb[:])
		buf.Write(body)
	}
	writeStr := func(b *bytes.Buffer, s string) {
		_ = binary.Write(b, binary.LittleEndian, uint32(len(s)))
		b.WriteString(s)
	}

	var msgIdxOff uint64
	if topic != "" {
		msgIdxOff = uint64(buf.Len())
		var mi bytes.Buffer
		_ = binary.Write(&mi, binary.LittleEndian, uint16(1))
		_ = binary.Write(&mi, binary.LittleEndian, uint32(32))
		_ = binary.Write(&mi, binary.LittleEndian, startNS)
		_ = binary.Write(&mi, binary.LittleEndian, uint64(0))
		_ = binary.Write(&mi, binary.LittleEndian, endNS)
		_ = binary.Write(&mi, binary.LittleEndian, uint64(100))
		appendRec(0x07, mi.Bytes())
	}

	summaryStart := uint64(buf.Len())

	var sb bytes.Buffer
	_ = binary.Write(&sb, binary.LittleEndian, uint16(1))
	schemaName := "galbot.sensor_proto.CompressedImage"
	if topic == "" {
		schemaName = "galbot.core_proto.StringValue"
	}
	writeStr(&sb, schemaName)
	writeStr(&sb, "protobuf")
	writeStr(&sb, "")
	appendRec(0x03, sb.Bytes())

	chTopic := topic
	if chTopic == "" {
		chTopic = "/meta/params"
	}
	var cb bytes.Buffer
	_ = binary.Write(&cb, binary.LittleEndian, uint16(1))
	_ = binary.Write(&cb, binary.LittleEndian, uint16(1))
	writeStr(&cb, chTopic)
	writeStr(&cb, "protobuf")
	_ = binary.Write(&cb, binary.LittleEndian, uint32(0))
	appendRec(0x04, cb.Bytes())

	if topic != "" {
		var cib bytes.Buffer
		_ = binary.Write(&cib, binary.LittleEndian, startNS)
		_ = binary.Write(&cib, binary.LittleEndian, endNS)
		_ = binary.Write(&cib, binary.LittleEndian, uint64(0))
		_ = binary.Write(&cib, binary.LittleEndian, uint64(0))
		_ = binary.Write(&cib, binary.LittleEndian, uint32(10))
		_ = binary.Write(&cib, binary.LittleEndian, uint16(1))
		_ = binary.Write(&cib, binary.LittleEndian, msgIdxOff)
		_ = binary.Write(&cib, binary.LittleEndian, uint64(0))
		_ = binary.Write(&cib, binary.LittleEndian, uint64(0))
		appendRec(0x08, cib.Bytes())
	}

	var stb bytes.Buffer
	_ = binary.Write(&stb, binary.LittleEndian, frames)
	_ = binary.Write(&stb, binary.LittleEndian, uint16(1))
	_ = binary.Write(&stb, binary.LittleEndian, uint32(1))
	_ = binary.Write(&stb, binary.LittleEndian, uint32(0))
	_ = binary.Write(&stb, binary.LittleEndian, uint32(0))
	_ = binary.Write(&stb, binary.LittleEndian, uint32(0))
	_ = binary.Write(&stb, binary.LittleEndian, startNS)
	_ = binary.Write(&stb, binary.LittleEndian, endNS)
	_ = binary.Write(&stb, binary.LittleEndian, uint32(10))
	_ = binary.Write(&stb, binary.LittleEndian, uint16(1))
	_ = binary.Write(&stb, binary.LittleEndian, frames)
	appendRec(0x0B, stb.Bytes())

	summaryOffsetStart := uint64(buf.Len())
	var fb bytes.Buffer
	_ = binary.Write(&fb, binary.LittleEndian, summaryStart)
	_ = binary.Write(&fb, binary.LittleEndian, summaryOffsetStart)
	_ = binary.Write(&fb, binary.LittleEndian, uint32(0))
	appendRec(0x02, fb.Bytes())
	buf.Write(mcapMagic)

	if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
		t.Fatalf("写入测试 MCAP 失败: %v", err)
	}
}

func TestScan_RootBatchItemLevelsAndAnomalies(t *testing.T) {
	root := t.TempDir()

	// 分组 1：batch_a（1 条正常，1 条缺失 FIN 且含 CANCELED，1 条损坏 MCAP，1 条多 FIN）
	batchA := filepath.Join(root, "batch_a")
	itemOK := filepath.Join(batchA, "item_01_ok")
	itemMissing := filepath.Join(batchA, "item_02_missing")
	itemBad := filepath.Join(batchA, "item_03_bad")
	itemMulti := filepath.Join(batchA, "item_04_multi")
	for _, p := range []string{itemOK, itemMissing, itemBad, itemMulti} {
		if err := os.MkdirAll(p, 0o755); err != nil {
			t.Fatal(err)
		}
	}

	writeSyntheticMcap(t, filepath.Join(itemOK, "R01.FIN.mcap"), "/cam_head_f/stereo_color_l/video", 1_000_000_000, 11_000_000_000, 300)
	if err := os.WriteFile(filepath.Join(itemMissing, "R02.CANCELED.mcap"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(itemBad, "R03.FIN.mcap"), []byte("corrupt"), 0o644); err != nil {
		t.Fatal(err)
	}
	writeSyntheticMcap(t, filepath.Join(itemMulti, "part1.FIN.mcap"), "/cam_head_f/stereo_color_l/video", 1_000_000_000, 4_000_000_000, 90)
	writeSyntheticMcap(t, filepath.Join(itemMulti, "part2.FIN.mcap"), "/cam_head_f/stereo_color_l/video", 5_000_000_000, 9_000_000_000, 120)

	// 分组 2：fail_data（空分组）
	if err := os.MkdirAll(filepath.Join(root, "fail_data"), 0o755); err != nil {
		t.Fatal(err)
	}

	// 测试 root 级扫描（默认顺序 Workers=1）
	resRoot, err := Scan(ScanOptions{Path: root, Workers: 1})
	if err != nil {
		t.Fatalf("root 扫描失败: %v", err)
	}
	if resRoot.Level != LevelRoot {
		t.Fatalf("期望层级 %s，实际 %s", LevelRoot, resRoot.Level)
	}
	if resRoot.DefaultTopic != "/cam_head_f/stereo_color_l/video" {
		t.Fatalf("默认 topic 选择异常: %s", resRoot.DefaultTopic)
	}
	if len(resRoot.Groups) != 2 {
		t.Fatalf("期望 2 个分组，实际 %d", len(resRoot.Groups))
	}
	items := resRoot.Groups[0].Items
	if len(items) != 4 {
		t.Fatalf("期望 4 条数据，实际 %d", len(items))
	}
	if items[0].Status != StatusOK || items[0].VideoTopics[0].DurationNS != 10_000_000_000 {
		t.Fatalf("正常条目状态或时长异常: %+v", items[0])
	}
	if items[1].Status != StatusMissingFin {
		t.Fatalf("缺失 FIN 条目状态异常: %+v", items[1])
	}
	if items[2].Status != StatusInvalidMcap {
		t.Fatalf("损坏 MCAP 条目状态异常: %+v", items[2])
	}
	if items[3].Status != StatusMultiFin || items[3].VideoTopics[0].DurationNS != 7_000_000_000 || items[3].VideoTopics[0].FrameCount != 210 {
		t.Fatalf("多 FIN 条目状态或累加异常: %+v", items[3])
	}
	if !resRoot.Groups[1].IsEmpty {
		t.Fatalf("空分组应标记 IsEmpty=true")
	}

	// 测试 batch 级扫描与并发一致
	resBatch, err := Scan(ScanOptions{Path: batchA, Workers: 2})
	if err != nil {
		t.Fatalf("batch 扫描失败: %v", err)
	}
	if resBatch.Level != LevelBatch || len(resBatch.Groups) != 1 || len(resBatch.Groups[0].Items) != 4 {
		t.Fatalf("batch 层级识别异常: %+v", resBatch)
	}

	// 测试 item 级扫描
	resItem, err := Scan(ScanOptions{Path: itemOK, Workers: 1})
	if err != nil {
		t.Fatalf("item 扫描失败: %v", err)
	}
	if resItem.Level != LevelItem || len(resItem.Groups) != 1 || resItem.Groups[0].Items[0].Status != StatusOK {
		t.Fatalf("item 层级识别异常: %+v", resItem)
	}
}

func TestDiscoverScanTargetsAndCacheLookup(t *testing.T) {
	base := t.TempDir()
	origTask := filepath.Join(base, "data_original", "PRT-544_site_001_op02", "20261209_095538_942_ep1")
	failTask := filepath.Join(base, "fail_data", "PRT-544_site_001_op02", "20261209_095741_770_ep2")
	yujianDir := filepath.Join(base, "yujian", "extra")
	for _, p := range []string{origTask, failTask, yujianDir} {
		if err := os.MkdirAll(p, 0o755); err != nil {
			t.Fatal(err)
		}
	}

	writeSyntheticMcap(t, filepath.Join(origTask, "R01.FIN.mcap"), "/cam_head_f/video", 1_000_000_000, 11_000_000_000, 300)
	if err := os.WriteFile(filepath.Join(origTask, ".qc_pass"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	writeSyntheticMcap(t, filepath.Join(failTask, "R02.FIN.mcap"), "/cam_head_f/video", 1_000_000_000, 6_000_000_000, 150)
	if err := os.WriteFile(filepath.Join(failTask, ".qc_fail"), nil, 0o600); err != nil {
		t.Fatal(err)
	}

	// 父目录展开应包含 data_original 和 fail_data 并忽略 yujian
	targets, err := DiscoverScanTargets([]string{base}, true)
	if err != nil || len(targets) != 2 {
		t.Fatalf("父目录展开失败: targets=%+v, err=%v", targets, err)
	}
	if targets[0].SourceBucket != BucketDataOriginal || targets[1].SourceBucket != BucketFailData {
		t.Fatalf("来源桶顺序异常: %+v", targets)
	}

	// 仅选 data_original 时联动同级 fail_data
	targetsLinked, err := DiscoverScanTargets([]string{filepath.Join(base, "data_original")}, true)
	if err != nil || len(targetsLinked) != 2 {
		t.Fatalf("联动 fail_data 失败: targets=%+v, err=%v", targetsLinked, err)
	}

	// 缓存命中测试
	cachedCalled := false
	res, err := Scan(ScanOptions{
		Path:         targets[0].Path,
		Workers:      1,
		SourceBucket: targets[0].SourceBucket,
		CacheLookup: func(req McapCacheLookup) (McapCacheEntry, bool) {
			cachedCalled = true
			return McapCacheEntry{
				GlobalDurationNS: 10_000_000_000,
				VideoTopics:      resVideoTopicsPlaceholder(),
			}, true
		},
	})
	if err != nil {
		t.Fatalf("带缓存扫描失败: %v", err)
	}
	if !cachedCalled {
		t.Fatalf("应触发缓存查询回调")
	}
	item := res.Groups[0].Items[0]
	if !item.CacheHit || item.PrimaryDurationNS != 10_000_000_000 || item.QCInfo == nil || item.QCInfo.QCStatus != "pass" {
		t.Fatalf("缓存结果或 QCInfo 异常: %+v", item)
	}
}

func resVideoTopicsPlaceholder() []mcap.TopicDuration {
	return []mcap.TopicDuration{
		{ChannelID: 1, Topic: "/cam_head_f/video", DurationNS: 10_000_000_000, FrameCount: 300},
	}
}

func TestIgnoreYujianDirectory(t *testing.T) {
	base := t.TempDir()
	origTask := filepath.Join(base, "data_original", "PRT-544_site_001_op02", "20261209_095538_942_ep1")
	origYujian := filepath.Join(base, "data_original", "yujian", "20261209_100000_000_ep_yujian")
	taskYujian := filepath.Join(base, "data_original", "PRT-544_site_001_op02", "yujian")
	failYujian := filepath.Join(base, "fail_data", "yujian", "20261209_100500_000_ep_fail_yujian")
	for _, p := range []string{origTask, origYujian, taskYujian, failYujian} {
		if err := os.MkdirAll(p, 0o755); err != nil {
			t.Fatal(err)
		}
	}

	writeSyntheticMcap(t, filepath.Join(origTask, "R01.FIN.mcap"), "/cam_head_f/video", 1_000_000_000, 11_000_000_000, 300)
	writeSyntheticMcap(t, filepath.Join(origYujian, "R02.FIN.mcap"), "/cam_head_f/video", 1_000_000_000, 21_000_000_000, 600)
	writeSyntheticMcap(t, filepath.Join(taskYujian, "R03.FIN.mcap"), "/cam_head_f/video", 1_000_000_000, 31_000_000_000, 900)
	writeSyntheticMcap(t, filepath.Join(failYujian, "R04.FIN.mcap"), "/cam_head_f/video", 1_000_000_000, 41_000_000_000, 1200)

	// 1. 扫描 data_original 时，同级 yujian 分组及任务下 yujian 子目录均不得进入结果
	resOrig, err := Scan(ScanOptions{Path: filepath.Join(base, "data_original"), Workers: 1})
	if err != nil {
		t.Fatalf("扫描 data_original 失败: %v", err)
	}
	if len(resOrig.Groups) != 1 || resOrig.Groups[0].Name != "PRT-544_site_001_op02" {
		t.Fatalf("期望仅保留正常任务分组，实际: %+v", resOrig.Groups)
	}
	if len(resOrig.Groups[0].Items) != 1 || resOrig.Groups[0].Items[0].Name != "20261209_095538_942_ep1" {
		t.Fatalf("期望忽略任务下 yujian 子目录，实际明细: %+v", resOrig.Groups[0].Items)
	}

	// 2. 扫描 fail_data 时，fail_data/yujian 同样跳过
	resFail, err := Scan(ScanOptions{Path: filepath.Join(base, "fail_data"), Workers: 1})
	if err != nil {
		t.Fatalf("扫描 fail_data 失败: %v", err)
	}
	if len(resFail.Groups) != 1 || !resFail.Groups[0].IsEmpty || len(resFail.Groups[0].Items) != 0 {
		t.Fatalf("期望 fail_data 仅剩空结果，实际: %+v", resFail.Groups)
	}

	// 3. 直接传入 data_original/yujian（含大小写变体），DiscoverScanTargets 应跳过且 Scan 返回空
	yujianRoot := filepath.Join(base, "data_original", "yujian")
	targets, err := DiscoverScanTargets([]string{yujianRoot}, true)
	if err != nil {
		t.Fatalf("DiscoverScanTargets 失败: %v", err)
	}
	if len(targets) != 0 {
		t.Fatalf("期望忽略 yujian 路径，实际 targets=%+v", targets)
	}
	resDirect, err := Scan(ScanOptions{Path: yujianRoot, Workers: 1})
	if err != nil {
		t.Fatalf("直接扫描 yujian 失败: %v", err)
	}
	if len(resDirect.Groups) != 0 {
		t.Fatalf("期望直接扫描 yujian 返回空分组，实际: %+v", resDirect.Groups)
	}
}
