package server

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/xuri/excelize/v2"

	"mcap-time/internal/statsdb"
)

// writeTestMcap 生成用于 server API 测试的最小合法 MCAP 文件
func writeTestMcap(t *testing.T, path string, startNS uint64, endNS uint64, frames uint64) {
	t.Helper()
	var buf bytes.Buffer
	buf.Write([]byte{0x89, 'M', 'C', 'A', 'P', '0', '\r', '\n'})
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

	msgIdxOff := uint64(buf.Len())
	var mi bytes.Buffer
	_ = binary.Write(&mi, binary.LittleEndian, uint16(1))
	_ = binary.Write(&mi, binary.LittleEndian, uint32(32))
	_ = binary.Write(&mi, binary.LittleEndian, startNS)
	_ = binary.Write(&mi, binary.LittleEndian, uint64(0))
	_ = binary.Write(&mi, binary.LittleEndian, endNS)
	_ = binary.Write(&mi, binary.LittleEndian, uint64(100))
	appendRec(0x07, mi.Bytes())

	summaryStart := uint64(buf.Len())
	var sb bytes.Buffer
	_ = binary.Write(&sb, binary.LittleEndian, uint16(1))
	writeStr(&sb, "galbot.sensor_proto.CompressedImage")
	writeStr(&sb, "protobuf")
	writeStr(&sb, "")
	appendRec(0x03, sb.Bytes())

	var cb bytes.Buffer
	_ = binary.Write(&cb, binary.LittleEndian, uint16(1))
	_ = binary.Write(&cb, binary.LittleEndian, uint16(1))
	writeStr(&cb, "/cam_head_f/video")
	writeStr(&cb, "protobuf")
	_ = binary.Write(&cb, binary.LittleEndian, uint32(0))
	appendRec(0x04, cb.Bytes())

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
	buf.Write([]byte{0x89, 'M', 'C', 'A', 'P', '0', '\r', '\n'})
	if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestStatsAPIEndToEnd(t *testing.T) {
	base := t.TempDir()
	epPass := filepath.Join(base, "data_original", "PRT-544_site_001_op02", "20261209_095538_942_ep1")
	epUncovered := filepath.Join(base, "data_original", "PRT-544_site_001_op02", "20261209_123000_000_ep3")
	epFail := filepath.Join(base, "fail_data", "PRT-544_site_001_op02", "20261209_140000_000_ep2")
	for _, p := range []string{epPass, epUncovered, epFail} {
		if err := os.MkdirAll(p, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(base, "人员.txt"), []byte("op01 8:00-12:00\nop02 13:00-18:00\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	writeTestMcap(t, filepath.Join(epPass, "R1.FIN.mcap"), 1_000_000_000, 11_000_000_000, 300)
	if err := os.WriteFile(filepath.Join(epPass, ".qc_pass"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	writeTestMcap(t, filepath.Join(epUncovered, "R3.FIN.mcap"), 1_000_000_000, 3_000_000_000, 60)
	if err := os.WriteFile(filepath.Join(epUncovered, ".qc_pass"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	writeTestMcap(t, filepath.Join(epFail, "R2.FIN.mcap"), 1_000_000_000, 6_000_000_000, 150)
	if err := os.WriteFile(filepath.Join(epFail, ".qc_fail"), nil, 0o600); err != nil {
		t.Fatal(err)
	}

	dbPath := filepath.Join(t.TempDir(), "api.db")
	store, err := statsdb.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	webFS := fstest.MapFS{"web/index.html": {Data: []byte("<html></html>")}}
	handler, err := NewHandler(Config{
		DefaultWorkers: 1,
		WebFS:          webFS,
		Store:          store,
		DBPath:         dbPath,
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. 触发 /api/scan 自动联动 fail_data + 入库
	scanReq := httptest.NewRequest(http.MethodPost, "/api/scan", strings.NewReader(`{"path":"`+strings.ReplaceAll(base, `\`, `\\`)+`","saveToDb":true,"autoIncludeFail":true}`))
	scanRec := httptest.NewRecorder()
	handler.ServeHTTP(scanRec, scanReq)
	if scanRec.Code != http.StatusOK {
		t.Fatalf("POST /api/scan 返回 %d: %s", scanRec.Code, scanRec.Body.String())
	}
	var scanResp scanAPIResponse
	if err := json.Unmarshal(scanRec.Body.Bytes(), &scanResp); err != nil {
		t.Fatal(err)
	}
	if scanResp.IngestSummary == nil || scanResp.IngestSummary.InsertedCount != 3 {
		t.Fatalf("入库汇总异常: %+v", scanResp.IngestSummary)
	}
	if scanResp.ScheduleUncoveredCount != 1 || len(scanResp.ScheduleWarnings) != 1 {
		t.Fatalf("应返回 1 条排班未覆盖告警，实际: count=%d, warnings=%+v", scanResp.ScheduleUncoveredCount, scanResp.ScheduleWarnings)
	}

	// 2. 查询 /api/stats/summary
	sumRec := httptest.NewRecorder()
	handler.ServeHTTP(sumRec, httptest.NewRequest(http.MethodGet, "/api/stats/summary", nil))
	if sumRec.Code != http.StatusOK {
		t.Fatalf("GET /api/stats/summary 返回 %d", sumRec.Code)
	}
	var sumResp statsdb.StatsSummaryResponse
	if err := json.Unmarshal(sumRec.Body.Bytes(), &sumResp); err != nil {
		t.Fatal(err)
	}
	if sumResp.KPI.TotalCount != 3 || sumResp.KPI.PassCount != 2 || sumResp.KPI.FailCount != 1 || sumResp.KPI.TotalDurationNS != 17_000_000_000 || sumResp.KPI.ScheduleUncoveredCount != 1 {
		t.Fatalf("KPI 数据异常: %+v", sumResp.KPI)
	}

	// 3. 查询 /api/stats/episodes/20261209_095538_942_ep1 详情
	detRec := httptest.NewRecorder()
	handler.ServeHTTP(detRec, httptest.NewRequest(http.MethodGet, "/api/stats/episodes/20261209_095538_942_ep1", nil))
	if detRec.Code != http.StatusOK {
		t.Fatalf("GET /api/stats/episodes/{id} 返回 %d: %s", detRec.Code, detRec.Body.String())
	}
	var detail statsdb.EpisodeDetailResponse
	if err := json.Unmarshal(detRec.Body.Bytes(), &detail); err != nil {
		t.Fatal(err)
	}
	if detail.OperatorCode != "op01" || detail.QCStatus != "pass" {
		t.Fatalf("单条详情归属或状态异常: %+v", detail)
	}

	// 4. 排班导入接口
	impRec := httptest.NewRecorder()
	handler.ServeHTTP(impRec, httptest.NewRequest(http.MethodPost, "/api/stats/schedules/import", strings.NewReader(`{"content":"op09 09:00-18:00"}`)))
	if impRec.Code != http.StatusOK {
		t.Fatalf("POST /api/stats/schedules/import 返回 %d: %s", impRec.Code, impRec.Body.String())
	}

	// 5. Excel (.xlsx) 导出接口
	xlsxRec := httptest.NewRecorder()
	handler.ServeHTTP(xlsxRec, httptest.NewRequest(http.MethodGet, "/api/stats/export/report.xlsx", nil))
	if xlsxRec.Code != http.StatusOK {
		t.Fatalf("Excel 导出异常: code=%d", xlsxRec.Code)
	}
	xf, err := excelize.OpenReader(bytes.NewReader(xlsxRec.Body.Bytes()))
	if err != nil {
		t.Fatalf("解析接口返回的 xlsx 失败: %v", err)
	}
	_ = xf.Close()
}
