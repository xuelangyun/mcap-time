package server

import (
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"mcap-time/internal/qcmeta"
	"mcap-time/internal/scanner"
	"mcap-time/internal/schedule"
	"mcap-time/internal/statsdb"
)

type scheduleImportRequest struct {
	Content  string `json:"content"`  // 粘贴的 人员.txt 文本内容
	FilePath string `json:"filePath"` // 本地 人员.txt 文件路径
}

type scheduleImportResponse struct {
	Rules    []schedule.Rule `json:"rules"`    // 导入后的最新排班规则列表
	Warnings []string        `json:"warnings"` // 解析非致命告警
}

type scheduleReplaceRequest struct {
	Rules []scheduleEditItem `json:"rules"` // 待保存的排班规则集合
}

type scheduleEditItem struct {
	WorkDate     string `json:"workDate"`     // 日期（YYYY-MM-DD；为空表示默认）
	OperatorCode string `json:"operatorCode"` // 人员编号
	StartText    string `json:"startText"`    // 开始时间（HH:MM）
	EndText      string `json:"endText"`      // 结束时间（HH:MM）
	Note         string `json:"note"`         // 备注
}

// registerStatsRoutes 注册人员时长统计、明细详情、排班管理与 CSV 导出接口
func registerStatsRoutes(mux *http.ServeMux, store *statsdb.Store) {
	mux.HandleFunc("GET /api/stats/summary", func(w http.ResponseWriter, r *http.Request) {
		if store == nil {
			writeJSON(w, http.StatusServiceUnavailable, errorResponse{Error: "统计数据库未启用"})
			return
		}
		res, err := store.QuerySummary(parseStatsFilter(r))
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, errorResponse{Error: fmt.Sprintf("查询人员统计失败: %v", err)})
			return
		}
		writeJSON(w, http.StatusOK, res)
	})

	mux.HandleFunc("GET /api/stats/episodes", func(w http.ResponseWriter, r *http.Request) {
		if store == nil {
			writeJSON(w, http.StatusServiceUnavailable, errorResponse{Error: "统计数据库未启用"})
			return
		}
		q := r.URL.Query()
		page, _ := strconv.Atoi(q.Get("page"))
		pageSize, _ := strconv.Atoi(q.Get("pageSize"))
		res, err := store.QueryEpisodes(statsdb.EpisodeListFilter{
			StatsFilter: parseStatsFilter(r),
			SortBy:      q.Get("sortBy"),
			SortOrder:   q.Get("sortOrder"),
			Page:        page,
			PageSize:    pageSize,
		})
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, errorResponse{Error: fmt.Sprintf("查询明细列表失败: %v", err)})
			return
		}
		writeJSON(w, http.StatusOK, res)
	})

	mux.HandleFunc("GET /api/stats/episodes/{episodeId}", func(w http.ResponseWriter, r *http.Request) {
		if store == nil {
			writeJSON(w, http.StatusServiceUnavailable, errorResponse{Error: "统计数据库未启用"})
			return
		}
		episodeID := strings.TrimSpace(r.PathValue("episodeId"))
		if episodeID == "" {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: "缺少 episodeId 参数"})
			return
		}
		detail, err := store.GetEpisodeDetail(episodeID)
		if err != nil {
			if statsdb.IsNotFound(err) {
				writeJSON(w, http.StatusNotFound, errorResponse{Error: "未找到对应的数据记录"})
				return
			}
			writeJSON(w, http.StatusInternalServerError, errorResponse{Error: fmt.Sprintf("查询数据详情失败: %v", err)})
			return
		}
		writeJSON(w, http.StatusOK, detail)
	})

	mux.HandleFunc("GET /api/stats/schedules", func(w http.ResponseWriter, r *http.Request) {
		if store == nil {
			writeJSON(w, http.StatusServiceUnavailable, errorResponse{Error: "统计数据库未启用"})
			return
		}
		rules, err := store.ListSchedules()
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, errorResponse{Error: fmt.Sprintf("读取排班规则失败: %v", err)})
			return
		}
		if rules == nil {
			rules = []schedule.Rule{}
		}
		writeJSON(w, http.StatusOK, scheduleImportResponse{Rules: rules})
	})

	mux.HandleFunc("POST /api/stats/schedules/import", func(w http.ResponseWriter, r *http.Request) {
		if store == nil {
			writeJSON(w, http.StatusServiceUnavailable, errorResponse{Error: "统计数据库未启用"})
			return
		}
		var req scheduleImportRequest
		if err := decodeJSONBody(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}

		content := req.Content
		source := "import_text"
		if fp := strings.TrimSpace(req.FilePath); fp != "" {
			clean := filepath.Clean(fp)
			data, err := os.ReadFile(clean)
			if err != nil {
				writeJSON(w, http.StatusBadRequest, errorResponse{Error: fmt.Sprintf("读取排班文件失败: %v", err)})
				return
			}
			content = string(data)
			source = "import_file:" + clean
		}
		if strings.TrimSpace(content) == "" {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: "请提供排班文本内容或有效的本地文件路径"})
			return
		}

		rules, warnings, err := schedule.ParseText(content, source)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		if err := store.ReplaceSchedules(rules); err != nil {
			writeJSON(w, http.StatusInternalServerError, errorResponse{Error: fmt.Sprintf("保存排班规则失败: %v", err)})
			return
		}
		saved, err := store.ListSchedules()
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, errorResponse{Error: fmt.Sprintf("读取已保存排班失败: %v", err)})
			return
		}
		writeJSON(w, http.StatusOK, scheduleImportResponse{
			Rules:    saved,
			Warnings: warnings,
		})
	})

	mux.HandleFunc("PUT /api/stats/schedules", func(w http.ResponseWriter, r *http.Request) {
		if store == nil {
			writeJSON(w, http.StatusServiceUnavailable, errorResponse{Error: "统计数据库未启用"})
			return
		}
		var req scheduleReplaceRequest
		if err := decodeJSONBody(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}

		rules := make([]schedule.Rule, 0, len(req.Rules))
		for idx, item := range req.Rules {
			op := strings.TrimSpace(item.OperatorCode)
			if op == "" {
				writeJSON(w, http.StatusBadRequest, errorResponse{Error: fmt.Sprintf("第 %d 条规则缺少人员编号", idx+1)})
				return
			}
			line := fmt.Sprintf("%s %s-%s", op, strings.TrimSpace(item.StartText), strings.TrimSpace(item.EndText))
			if wd := strings.TrimSpace(item.WorkDate); wd != "" {
				line = wd + " " + line
			}
			parsed, _, err := schedule.ParseText(line, "manual")
			if err != nil || len(parsed) != 1 {
				writeJSON(w, http.StatusBadRequest, errorResponse{Error: fmt.Sprintf("第 %d 条排班格式无效: %v", idx+1, err)})
				return
			}
			parsed[0].Note = strings.TrimSpace(item.Note)
			rules = append(rules, parsed[0])
		}

		if err := store.ReplaceSchedules(rules); err != nil {
			writeJSON(w, http.StatusInternalServerError, errorResponse{Error: fmt.Sprintf("保存排班规则失败: %v", err)})
			return
		}
		saved, err := store.ListSchedules()
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, errorResponse{Error: fmt.Sprintf("读取已保存排班失败: %v", err)})
			return
		}
		if saved == nil {
			saved = []schedule.Rule{}
		}
		writeJSON(w, http.StatusOK, scheduleImportResponse{Rules: saved})
	})

	mux.HandleFunc("GET /api/stats/export/operators.csv", func(w http.ResponseWriter, r *http.Request) {
		if store == nil {
			writeJSON(w, http.StatusServiceUnavailable, errorResponse{Error: "统计数据库未启用"})
			return
		}
		w.Header().Set("Content-Type", "text/csv; charset=utf-8")
		w.Header().Set("Content-Disposition", `attachment; filename="operators-duration-summary.csv"`)
		w.Header().Set("Cache-Control", "no-store")
		if err := store.WriteOperatorsCSV(w, parseStatsFilter(r)); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
	})

	mux.HandleFunc("GET /api/stats/export/episodes.csv", func(w http.ResponseWriter, r *http.Request) {
		if store == nil {
			writeJSON(w, http.StatusServiceUnavailable, errorResponse{Error: "统计数据库未启用"})
			return
		}
		w.Header().Set("Content-Type", "text/csv; charset=utf-8")
		w.Header().Set("Content-Disposition", `attachment; filename="episodes-duration-detail.csv"`)
		w.Header().Set("Cache-Control", "no-store")
		if err := store.WriteEpisodesCSV(w, parseStatsFilter(r)); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
	})
}

func parseStatsFilter(r *http.Request) statsdb.StatsFilter {
	q := r.URL.Query()
	return statsdb.StatsFilter{
		DateFrom:     strings.TrimSpace(q.Get("dateFrom")),
		DateTo:       strings.TrimSpace(q.Get("dateTo")),
		OperatorCode: strings.TrimSpace(q.Get("operatorCode")),
		TaskCode:     strings.TrimSpace(q.Get("taskCode")),
		QCStatus:     strings.TrimSpace(q.Get("qcStatus")),
		Uploaded:     strings.TrimSpace(q.Get("uploaded")),
		Keyword:      strings.TrimSpace(q.Get("keyword")),
	}
}

func assignOperatorForItem(item scanner.ItemResult, diskRules []schedule.Rule, dbRules []schedule.Rule) schedule.MatchResult {
	secOfDay := 0
	hasTime := false
	if item.OperateUnixNS > 0 {
		t := time.Unix(0, item.OperateUnixNS).In(time.Local)
		secOfDay = t.Hour()*3600 + t.Minute()*60 + t.Second()
		hasTime = true
	}
	return schedule.AssignOperator(schedule.AssignRequest{
		OperateDate:        item.OperateDate,
		OperateSecondOfDay: secOfDay,
		HasOperateTime:     hasTime,
		DirSuffix:          item.DirOperatorSuffix,
		DiskRules:          diskRules,
		DBRules:            dbRules,
	})
}

func toIngestRecord(item scanner.ItemResult, relPath string) statsdb.EpisodeIngestRecord {
	primaryFin := ""
	if len(item.FinFiles) > 0 {
		primaryFin = item.FinFiles[0]
	}
	var qcInfo qcmeta.EpisodeQCInfo
	if item.QCInfo != nil {
		qcInfo = *item.QCInfo
	}
	return statsdb.EpisodeIngestRecord{
		EpisodeID:           item.Name,
		RelativePath:        relPath,
		SourceBucket:        item.SourceBucket,
		TaskDir:             item.TaskDir,
		TaskCode:            item.TaskCode,
		SiteCode:            item.SiteCode,
		DirOperatorSuffix:   item.DirOperatorSuffix,
		OperateTime:         item.OperateTime,
		OperateUnixNS:       item.OperateUnixNS,
		OperateDate:         item.OperateDate,
		OperateTimeSource:   item.OperateTimeSource,
		OperatorCode:        item.OperatorCode,
		OperatorSource:      item.OperatorSource,
		MatchedScheduleRule: item.MatchedScheduleRule,
		ScanStatus:          item.Status,
		ScanError:           item.ErrorMessage,
		FinFiles:            item.FinFiles,
		PrimaryFinFile:      primaryFin,
		FinFileSize:         item.FileSize,
		FinMtimeNS:          item.FinMtimeNS,
		PrimaryTopic:        item.PrimaryTopic,
		PrimaryDurationNS:   item.PrimaryDurationNS,
		PrimaryFrameCount:   item.PrimaryFrameCount,
		GlobalStartNS:       item.GlobalStartNS,
		GlobalEndNS:         item.GlobalEndNS,
		GlobalDurationNS:    item.GlobalDurationNS,
		TotalMessages:       item.TotalMessages,
		VideoTopics:         item.VideoTopics,
		CacheHit:            item.CacheHit,
		QC:                  qcInfo,
	}
}
