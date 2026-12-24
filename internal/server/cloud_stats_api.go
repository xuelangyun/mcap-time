package server

import (
	"bytes"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"mcap-time/internal/cloudpg"
	"mcap-time/internal/statsdb"
)

// registerCloudStatsRoutes 注册云端 PostgreSQL 集中统计汇总、同步状态与 Excel 导出接口
func registerCloudStatsRoutes(mux *http.ServeMux, mgr *cloudpg.Manager) {
	writeUnavailable := func(w http.ResponseWriter) {
		writeJSON(w, http.StatusServiceUnavailable, errorResponse{
			Error: cloudpg.ErrCloudUnavailable.Error(),
		})
	}

	mux.HandleFunc("GET /api/cloud-stats/status", func(w http.ResponseWriter, r *http.Request) {
		if mgr == nil {
			writeJSON(w, http.StatusOK, cloudpg.CloudSyncStatusResponse{
				Online:    false,
				LastError: "云端同步模块未启用",
			})
			return
		}
		// 即使云端 PG 离线也返回 200 OK + online:false，供前端平滑展示状态徽标
		writeJSON(w, http.StatusOK, mgr.StatusSnapshot())
	})

	mux.HandleFunc("POST /api/cloud-stats/sync", func(w http.ResponseWriter, r *http.Request) {
		if mgr == nil {
			writeJSON(w, http.StatusOK, cloudpg.CloudSyncStatusResponse{
				Online:    false,
				LastError: "云端同步模块未启用",
			})
			return
		}
		writeJSON(w, http.StatusOK, mgr.SyncNow(r.Context()))
	})

	mux.HandleFunc("GET /api/cloud-stats/summary", func(w http.ResponseWriter, r *http.Request) {
		if mgr == nil {
			writeUnavailable(w)
			return
		}
		res, err := mgr.QuerySummary(r.Context(), parseStatsFilter(r))
		if err != nil {
			if errors.Is(err, cloudpg.ErrCloudUnavailable) {
				writeUnavailable(w)
				return
			}
			writeJSON(w, http.StatusInternalServerError, errorResponse{Error: fmt.Sprintf("查询云端人员统计失败: %v", err)})
			return
		}
		writeJSON(w, http.StatusOK, res)
	})

	mux.HandleFunc("GET /api/cloud-stats/episodes", func(w http.ResponseWriter, r *http.Request) {
		if mgr == nil {
			writeUnavailable(w)
			return
		}
		q := r.URL.Query()
		page, _ := strconv.Atoi(q.Get("page"))
		pageSize, _ := strconv.Atoi(q.Get("pageSize"))
		res, err := mgr.QueryEpisodes(r.Context(), statsdb.EpisodeListFilter{
			StatsFilter: parseStatsFilter(r),
			SortBy:      q.Get("sortBy"),
			SortOrder:   q.Get("sortOrder"),
			Page:        page,
			PageSize:    pageSize,
		})
		if err != nil {
			if errors.Is(err, cloudpg.ErrCloudUnavailable) {
				writeUnavailable(w)
				return
			}
			writeJSON(w, http.StatusInternalServerError, errorResponse{Error: fmt.Sprintf("查询云端明细列表失败: %v", err)})
			return
		}
		writeJSON(w, http.StatusOK, res)
	})

	mux.HandleFunc("GET /api/cloud-stats/episodes/{episodeId}", func(w http.ResponseWriter, r *http.Request) {
		if mgr == nil {
			writeUnavailable(w)
			return
		}
		episodeID := strings.TrimSpace(r.PathValue("episodeId"))
		if episodeID == "" {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: "缺少 episodeId 参数"})
			return
		}
		detail, err := mgr.GetEpisodeDetail(r.Context(), episodeID)
		if err != nil {
			if errors.Is(err, cloudpg.ErrCloudUnavailable) {
				writeUnavailable(w)
				return
			}
			if cloudpg.IsNotFound(err) {
				writeJSON(w, http.StatusNotFound, errorResponse{Error: "未在云端找到对应的数据记录"})
				return
			}
			writeJSON(w, http.StatusInternalServerError, errorResponse{Error: fmt.Sprintf("查询云端数据详情失败: %v", err)})
			return
		}
		writeJSON(w, http.StatusOK, detail)
	})

	mux.HandleFunc("GET /api/cloud-stats/export/report.xlsx", func(w http.ResponseWriter, r *http.Request) {
		if mgr == nil {
			writeUnavailable(w)
			return
		}
		var buf bytes.Buffer
		if err := mgr.WriteStatsExcel(r.Context(), &buf, parseStatsFilter(r)); err != nil {
			if errors.Is(err, cloudpg.ErrCloudUnavailable) {
				writeUnavailable(w)
				return
			}
			writeJSON(w, http.StatusInternalServerError, errorResponse{Error: fmt.Sprintf("导出云端 Excel 失败: %v", err)})
			return
		}
		w.Header().Set("Content-Type", "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")
		w.Header().Set("Content-Disposition", `attachment; filename="mcap-cloud-duration-report.xlsx"`)
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write(buf.Bytes())
	})
}
