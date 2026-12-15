package qcmeta

import (
	"os"
	"path/filepath"
	"testing"
)

func TestParseOperateTimeAndTaskDir(t *testing.T) {
	op := ParseOperateTime("20261209_095538_942_2d2b792c76d94938ba211934bfd5c94d", 0, 0, "")
	if !op.Valid || op.OperateDate != "2026-12-09" || op.TimeSource != "folder_name" {
		t.Fatalf("解析文件夹名操作时间异常: %+v", op)
	}
	wantSec := 9*3600 + 55*60 + 38
	if op.SecondOfDay != wantSec {
		t.Fatalf("期望秒数 %d，实际 %d", wantSec, op.SecondOfDay)
	}

	fallback := ParseOperateTime("invalid_episode_id", 1796781338949424946, 0, "")
	if !fallback.Valid || fallback.TimeSource != "mcap_first_frame" {
		t.Fatalf("MCAP 回退时间解析异常: %+v", fallback)
	}

	task := ParseTaskDir("PRT-544_site_001_op02")
	if task.TaskCode != "PRT-544" || task.SiteCode != "site_001" || task.OperatorSuffix != "op02" {
		t.Fatalf("任务目录解析异常: %+v", task)
	}
}

func TestInspectEpisodeDir(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, PassMarkerFile), nil, 0o600); err != nil {
		t.Fatalf("创建 .qc_pass 失败: %v", err)
	}
	qcJSON := `{"status":"pass","task_id":"PRT-544","inspector":{"id":"u1","username":"tq001","supplier":"无锡天奇"},"collection_duration_seconds":88.5}`
	if err := os.WriteFile(filepath.Join(dir, QCRecordFile), []byte(qcJSON), 0o600); err != nil {
		t.Fatalf("写入 qc_record.json 失败: %v", err)
	}
	uploadJSON := `{"status":"complete","uploadId":"up-1","prefix":"wxtq/p/e/","completedAt":"2026-12-14T02:58:37Z","identity":{"finalFile":"a.FIN.mcap","size":123,"recordSha256":"abc"}}`
	if err := os.WriteFile(filepath.Join(dir, UploadReceiptFile), []byte(uploadJSON), 0o600); err != nil {
		t.Fatalf("写入 .qc_upload.json 失败: %v", err)
	}

	info := InspectEpisodeDir(dir, false)
	if info.QCStatus != QCStatusPass || !info.HasPassMarker || !info.Uploaded {
		t.Fatalf("质检状态或上传状态解析错误: %+v", info)
	}
	if info.InspectorUsername != "tq001" || info.TaskID != "PRT-544" || info.UploadID != "up-1" {
		t.Fatalf("质检员或上传信息解析错误: %+v", info)
	}

	// 在 fail_data 下即使只有 fail_dir 也应判为 fail
	failDir := t.TempDir()
	failInfo := InspectEpisodeDir(failDir, true)
	if failInfo.QCStatus != QCStatusFail {
		t.Fatalf("fail_data 下状态应为 fail，实际 %s", failInfo.QCStatus)
	}
}
