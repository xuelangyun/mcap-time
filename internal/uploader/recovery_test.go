package uploader

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"mcap-time/internal/statsdb"
)

func buildMinimalMCAPWithStats(t *testing.T, startNS, endNS uint64) string {
	t.Helper()
	var buf bytes.Buffer
	buf.Write(mcapMagicBytes)

	// Summary start offset right after header magic
	summaryStart := uint64(buf.Len())
	// Opcode 11 Statistics (46 bytes payload): msgCount(8)+schemaCount(2)+chanCount(4)+attachCount(4)+metaCount(4)+chunkCount(4)+start(8)+end(8)+...
	statsPayload := make([]byte, 46)
	binary.LittleEndian.PutUint64(statsPayload[0:8], 10)
	binary.LittleEndian.PutUint64(statsPayload[26:34], startNS)
	binary.LittleEndian.PutUint64(statsPayload[34:42], endNS)
	buf.WriteByte(11)
	_ = binary.Write(&buf, binary.LittleEndian, uint64(len(statsPayload)))
	buf.Write(statsPayload)

	// Footer (opcode 2, len 20, payload: summaryStart(8)+summaryOffsetStart(8)+summaryCRC(4)) + trailing magic
	buf.WriteByte(2)
	_ = binary.Write(&buf, binary.LittleEndian, uint64(20))
	_ = binary.Write(&buf, binary.LittleEndian, summaryStart)
	_ = binary.Write(&buf, binary.LittleEndian, uint64(0))
	_ = binary.Write(&buf, binary.LittleEndian, uint32(0))
	buf.Write(mcapMagicBytes)

	p := filepath.Join(t.TempDir(), "test.FIN.mcap")
	if err := os.WriteFile(p, buf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestReadRecordingTimingAndInferCollection(t *testing.T) {
	mcapPath := buildMinimalMCAPWithStats(t, 1765245338_123456789, 1765245398_623456789)
	timing, err := ReadRecordingTiming(mcapPath)
	if err != nil {
		t.Fatalf("解析 MCAP 时间失败: %v", err)
	}
	if timing.Source != "statistics" {
		t.Fatalf("期望 source=statistics, 实际=%s", timing.Source)
	}
	if timing.StartTimeUnix != "1765245338.123456789" || timing.EndTimeUnix != "1765245398.623456789" {
		t.Fatalf("格式化 Unix 时间不符: %+v", timing)
	}
	if timing.DurationSeconds < 60.49 || timing.DurationSeconds > 60.51 {
		t.Fatalf("时长不符: %f", timing.DurationSeconds)
	}

	tasks := []CloudTask{
		{ID: "PRT-544", Name: "整理桌面", SceneName: "home_01"},
	}
	inf := InferCollection("PRT-544_site_003_op07", tasks)
	if inf.TaskID != "PRT-544" || inf.EnvironmentID != "site_3" && inf.EnvironmentID != "site_003" {
		// site正则保留原数字串
		t.Fatalf("推断异常: %+v", inf)
	}
	if inf.EnvironmentID != "site_003" || inf.OperatorID != "07" {
		t.Fatalf("推断 site/operator 异常: %+v", inf)
	}
}

func TestRestoreCloudMetadataAndQuality(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "PRT-544", "ep-uuid-1")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	origMeta := []byte(`{"episode-uuid":"ep-uuid-1","operator-id":"old"}`)
	if err := os.WriteFile(filepath.Join(dir, "meta.json"), origMeta, 0o600); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(origMeta)
	expected := &ManifestEntry{
		Path:   "meta.json",
		Size:   int64(len(origMeta)),
		SHA256: hex.EncodeToString(sum[:]),
	}
	err := RestoreCloudMetadata(RestoreMetadataRequest{
		Directory: dir,
		MetaRaw:   json.RawMessage(`{"episode-uuid":"ep-uuid-1","operator-id":"cloud-op"}`),
		Expected:  expected,
		ReviewID:  "rev-1",
		Fields:    []string{"operator-id"},
	})
	if err != nil {
		t.Fatalf("RestoreCloudMetadata 失败: %v", err)
	}
	updated, _ := os.ReadFile(filepath.Join(dir, "meta.json"))
	if !bytes.Contains(updated, []byte("cloud-op")) {
		t.Fatalf("meta.json 未被替换为云端版本: %s", string(updated))
	}
	if _, err := os.Stat(filepath.Join(dir, ".qc-cloud-recovery", "meta-"+expected.SHA256+".json")); err != nil {
		t.Fatalf("未生成原 meta.json 备份: %v", err)
	}

	// 测试 RestoreCloudQuality
	manifest, err := CreateManifest(nil, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	err = RestoreCloudQuality(RestoreQualityRequest{
		RecoveryRoot: t.TempDir(),
		Directory:    dir,
		Manifest:     manifest,
		Reference: CloudQualityReference{
			Kind:       "cloud-quality-record",
			Meta:       json.RawMessage(`{"episode-uuid":"ep-uuid-1","task-id":"PRT-544"}`),
			Inspection: json.RawMessage(`{"episode_uuid":"ep-uuid-1","status":"pass"}`),
			Review:     CloudReviewRecord{ID: "rev-2", Status: "pass"},
		},
	})
	if err != nil {
		t.Fatalf("RestoreCloudQuality 失败: %v", err)
	}
	st, err := ReadEpisodeStatus(dir, "pending")
	if err != nil || st != "pass" {
		t.Fatalf("恢复后质检标记异常: st=%s err=%v", st, err)
	}
}

func TestRecoveryMetadataWithSQLiteStore(t *testing.T) {
	store, err := statsdb.Open(filepath.Join(t.TempDir(), "rec.db"))
	if err != nil {
		t.Fatalf("打开 SQLite 失败: %v", err)
	}
	defer store.Close()

	stateDir := t.TempDir()
	recRoot := ""
	epDir := filepath.Join(t.TempDir(), "PRT-584_site_006_op11", "20261216_090552_324_ep2")
	if err := os.MkdirAll(epDir, 0o755); err != nil {
		t.Fatal(err)
	}
	origMeta := []byte(`{"episode-uuid":"20261216_090552_324_ep2","operator-id":"op11"}`)
	if err := os.WriteFile(filepath.Join(epDir, "meta.json"), origMeta, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(epDir, "qc_record.json"), []byte(`{"episode_uuid":"20261216_090552_324_ep2","status":"pending"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	srcMCAP := buildMinimalMCAPWithStats(t, 1765245338_000000000, 1765245358_000000000)

	_, err = SaveAutoAcceptMetadata(SaveAutoAcceptMetadataRequest{
		Store:        store,
		RecoveryRoot: recRoot,
		Row: EpisodeRow{
			ID:        "PRT-584_site_006_op11/20261216_090552_324_ep2",
			Task:      "PRT-584_site_006_op11",
			UUID:      "20261216_090552_324_ep2",
			Directory: epDir,
			File:      srcMCAP,
		},
		Task:       CloudTask{ID: "PRT-584", Name: "桌面清理"},
		EnvID:      "site_006",
		OperatorID: "op11",
		User:       CloudUser{ID: "u1", Username: "inspector1"},
		Timing:     RecordingTiming{StartTimeNs: "1765245338000000000", EndTimeNs: "1765245358000000000", DurationSeconds: 20, Source: "statistics"},
	})
	if err != nil {
		t.Fatalf("SaveAutoAcceptMetadata(Store) 失败: %v", err)
	}
	if _, err := os.Stat(filepath.Join(stateDir, "metadata-recovery")); !os.IsNotExist(err) {
		t.Fatalf("启用 SQLite 后不应生成 metadata-recovery 目录")
	}
	if hasOrig, err := store.HasOriginalMetaBackup(directorySHA256(epDir)); err != nil || !hasOrig {
		t.Fatalf("未将原 before_qc 备份写入 upload_metadata_backups: hasOrig=%v err=%v", hasOrig, err)
	}
	var totalBackups int
	if err := store.DB().QueryRow(`SELECT COUNT(*) FROM upload_metadata_backups`).Scan(&totalBackups); err != nil || totalBackups < 2 {
		t.Fatalf("期望至少存在 before_qc 与 pending_save 两条备份记录，实际 %d (err=%v)", totalBackups, err)
	}
}
