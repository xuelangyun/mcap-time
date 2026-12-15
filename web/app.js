import { formatHMS, formatBytes } from "./js/core/format.js";

(() => {
  "use strict";

  const STATUS_LABELS = {
    ok: "正常",
    missing_fin: "缺失 FIN",
    multi_fin: "多 FIN 告警",
    invalid_mcap: "MCAP 异常",
    no_video_topic: "无视频 Topic"
  };

  const LEVEL_LABELS = {
    root: "合集层",
    batch: "任务层",
    item: "单条层",
    multi: "多路径"
  };

  const QC_LABELS = {
    pass: "合格",
    fail: "不合格",
    pending: "待质检"
  };

  const OP_SOURCE_LABELS = {
    disk_schedule: "磁盘排班",
    db_schedule: "库内排班",
    dir_suffix: "目录后缀",
    unassigned: "未分配"
  };

  const state = {
    activeTab: "scan", // scan | stats
    scanResult: null,
    scanMetricsCache: null,
    paths: [],
    filterMode: "all", // all | ok | error
    detailStatusFilter: "", // "" | ok | missing_fin | multi_fin | invalid_mcap | no_video_topic
    detailQcFilter: "", // "" | pass | fail | pending
    detailUploadFilter: "", // "" | yes | no
    detailDurationSort: "", // "" | "ascending" | "descending"
    overviewSort: { key: "", direction: "" }, // key: "" | "passRate" | "duration"
    durationMinSeconds: "",
    durationMaxSeconds: "",
    selectedGroupName: null,
    selectedGroupOperatorCode: null,
    dirBrowseCurrent: "",
    dirBrowseParent: "",
    dirBrowseIsRoot: true,
    dirBrowsePurpose: "scan", // scan | stats_ingest
    pendingDelete: null,
    shutdownInProgress: false,
    statsLoadedOnce: false,
    statsFilter: {
      dateFrom: "",
      dateTo: "",
      operatorCode: "",
      taskCode: "",
      qcStatus: "",
      scanStatus: "",
      uploaded: "",
      keyword: "",
      onlyUncovered: false
    },
    statsPage: 1,
    statsPageSize: 20,
    statsSortBy: "operate_time",
    statsSortOrder: "desc",
    statsTotalEpisodes: 0,
    scheduleRows: []
  };

  const collator = new Intl.Collator(undefined, { numeric: true, sensitivity: "base" });

  const el = {
    envBadge: document.getElementById("envBadge"),
    exitBtn: document.getElementById("exitBtn"),
    shutdownDialog: document.getElementById("shutdownDialog"),
    shutdownError: document.getElementById("shutdownError"),
    shutdownConfirmBtn: document.getElementById("shutdownConfirmBtn"),
    shutdownOverlay: document.getElementById("shutdownOverlay"),
    scanForm: document.getElementById("scanForm"),
    pathTags: document.getElementById("pathTags"),
    clearPathsBtn: document.getElementById("clearPathsBtn"),
    browseBtn: document.getElementById("browseBtn"),
    scanBtn: document.getElementById("scanBtn"),
    minDurationInput: document.getElementById("minDurationInput"),
    maxDurationInput: document.getElementById("maxDurationInput"),
    clearDurationFilterBtn: document.getElementById("clearDurationFilterBtn"),
    filterAllBtn: document.getElementById("filterAllBtn"),
    filterOkBtn: document.getElementById("filterOkBtn"),
    filterErrBtn: document.getElementById("filterErrBtn"),
    detailStatusFilter: document.getElementById("detailStatusFilter"),
    detailQcFilter: document.getElementById("detailQcFilter"),
    detailUploadFilter: document.getElementById("detailUploadFilter"),
    countAll: document.getElementById("countAll"),
    countOk: document.getElementById("countOk"),
    countErr: document.getElementById("countErr"),
    errorBanner: document.getElementById("errorBanner"),
    statusNotice: document.getElementById("statusNotice"),
    scheduleWarningBanner: document.getElementById("scheduleWarningBanner"),
    summarySection: document.getElementById("summarySection"),
    sumDurationMain: document.getElementById("sumDurationMain"),
    sumDurationSub: document.getElementById("sumDurationSub"),
    sumLevelText: document.getElementById("sumLevelText"),
    sumScanMeta: document.getElementById("sumScanMeta"),
    sumOkCount: document.getElementById("sumOkCount"),
    sumFramesText: document.getElementById("sumFramesText"),
    anomalyCard: document.getElementById("anomalyCard"),
    sumErrCount: document.getElementById("sumErrCount"),
    sumErrHint: document.getElementById("sumErrHint"),
    emptyState: document.getElementById("emptyState"),
    groupOverviewContainer: document.getElementById("groupOverviewContainer"),
    detailPanel: document.getElementById("detailPanel"),
    detailHeadingText: document.getElementById("detailHeadingText"),
    clearGroupBtn: document.getElementById("clearGroupBtn"),
    sortStatus: document.getElementById("sortStatus"),
    detailTableContainer: document.getElementById("detailTableContainer"),
    dirDialog: document.getElementById("dirDialog"),
    dirRootsBtn: document.getElementById("dirRootsBtn"),
    dirUpBtn: document.getElementById("dirUpBtn"),
    dirCurrentPath: document.getElementById("dirCurrentPath"),
    dirError: document.getElementById("dirError"),
    dirList: document.getElementById("dirList"),
    dirConfirmBtn: document.getElementById("dirConfirmBtn"),
    deleteDialog: document.getElementById("deleteDialog"),
    deleteItemName: document.getElementById("deleteItemName"),
    deleteItemPath: document.getElementById("deleteItemPath"),
    deleteItemInfo: document.getElementById("deleteItemInfo"),
    deleteError: document.getElementById("deleteError"),
    deleteCancelBtn: document.getElementById("deleteCancelBtn"),
    deleteConfirmBtn: document.getElementById("deleteConfirmBtn"),
    videoDialog: document.getElementById("videoDialog"),
    videoTitle: document.getElementById("videoTitle"),
    videoPlayer: document.getElementById("videoPlayer"),
    videoImage: document.getElementById("videoImage"),
    videoStatus: document.getElementById("videoStatus"),
    tabScanBtn: document.getElementById("tabScanBtn"),
    tabStatsBtn: document.getElementById("tabStatsBtn"),
    savedCountBadge: document.getElementById("savedCountBadge"),
    scanPanel: document.getElementById("scanPanel"),
    statsPanel: document.getElementById("statsPanel"),
    autoFailToggle: document.getElementById("autoFailToggle"),
    saveToDbToggle: document.getElementById("saveToDbToggle"),
    statsIngestBtn: document.getElementById("statsIngestBtn"),
    openScheduleBtn: document.getElementById("openScheduleBtn"),
    refreshStatsBtn: document.getElementById("refreshStatsBtn"),
    dbPathNote: document.getElementById("dbPathNote"),
    exportExcelBtn: document.getElementById("exportExcelBtn"),
    statsFilterForm: document.getElementById("statsFilterForm"),
    statsDateFrom: document.getElementById("statsDateFrom"),
    statsDateTo: document.getElementById("statsDateTo"),
    statsOperatorSelect: document.getElementById("statsOperatorSelect"),
    statsTaskSelect: document.getElementById("statsTaskSelect"),
    statsQcSelect: document.getElementById("statsQcSelect"),
    statsScanStatusSelect: document.getElementById("statsScanStatusSelect"),
    statsUploadedSelect: document.getElementById("statsUploadedSelect"),
    statsKeywordInput: document.getElementById("statsKeywordInput"),
    statsResetFilterBtn: document.getElementById("statsResetFilterBtn"),
    statsErrorBanner: document.getElementById("statsErrorBanner"),
    statsNoticeBanner: document.getElementById("statsNoticeBanner"),
    statsScheduleWarnBanner: document.getElementById("statsScheduleWarnBanner"),
    kpiTotalDuration: document.getElementById("kpiTotalDuration"),
    kpiTotalSub: document.getElementById("kpiTotalSub"),
    kpiPassDuration: document.getElementById("kpiPassDuration"),
    kpiPassSub: document.getElementById("kpiPassSub"),
    kpiFailDuration: document.getElementById("kpiFailDuration"),
    kpiFailSub: document.getElementById("kpiFailSub"),
    kpiPendingDuration: document.getElementById("kpiPendingDuration"),
    kpiPendingSub: document.getElementById("kpiPendingSub"),
    kpiUploadedDuration: document.getElementById("kpiUploadedDuration"),
    kpiUploadedSub: document.getElementById("kpiUploadedSub"),
    clearOperatorDrillBtn: document.getElementById("clearOperatorDrillBtn"),
    operatorsSummaryContainer: document.getElementById("operatorsSummaryContainer"),
    statsEpisodesHeading: document.getElementById("statsEpisodesHeading"),
    statsSortSelect: document.getElementById("statsSortSelect"),
    statsEpisodesContainer: document.getElementById("statsEpisodesContainer"),
    episodesPagination: document.getElementById("episodesPagination"),
    episodesPageInfo: document.getElementById("episodesPageInfo"),
    epPrevPageBtn: document.getElementById("epPrevPageBtn"),
    epNextPageBtn: document.getElementById("epNextPageBtn"),
    episodeDetailDialog: document.getElementById("episodeDetailDialog"),
    epDetailTitle: document.getElementById("epDetailTitle"),
    epDetailBody: document.getElementById("epDetailBody"),
    scheduleDialog: document.getElementById("scheduleDialog"),
    scheduleFilePathInput: document.getElementById("scheduleFilePathInput"),
    importScheduleFileBtn: document.getElementById("importScheduleFileBtn"),
    scheduleTextInput: document.getElementById("scheduleTextInput"),
    importScheduleTextBtn: document.getElementById("importScheduleTextBtn"),
    addScheduleRowBtn: document.getElementById("addScheduleRowBtn"),
    scheduleRowsBody: document.getElementById("scheduleRowsBody"),
    scheduleError: document.getElementById("scheduleError"),
    saveScheduleBtn: document.getElementById("saveScheduleBtn")
  };

  let noticeTimer = null;
  let videoPlayToken = 0;
  let statsController = null;
  let statsControllerPromise = null;
  let detailRenderPending = false;

  // 初始化事件与默认配置
  async function init() {
    bindEvents();
    setupDialogLightDismissFallback(el.dirDialog);
    setupDialogLightDismissFallback(el.episodeDetailDialog);
    setupDialogLightDismissFallback(el.scheduleDialog);
    try {
      const resp = await fetch("/api/config");
      if (resp.ok) {
        const cfg = await resp.json();
        const modeText = cfg.defaultWorkers <= 1 ? "顺序扫描" : `并发 ${cfg.defaultWorkers}`;
        el.envBadge.textContent = `${cfg.os} · ${modeText}`;
        el.exitBtn.hidden = !cfg.canShutdown;
        if (typeof cfg.totalSavedEpisodes === "number") {
          el.savedCountBadge.textContent = String(cfg.totalSavedEpisodes);
        }
        if (cfg.dbPath) {
          el.dbPathNote.textContent = `SQLite: ${cfg.dbPath}`;
          el.dbPathNote.title = cfg.dbPath;
        }
        if (cfg.defaultRoot) {
          state.paths = splitPaths(cfg.defaultRoot);
          renderPathTags();
          await runScan();
        } else {
          renderPathTags();
        }
      }
    } catch (_) {
      el.envBadge.textContent = "已连接";
      renderPathTags();
    }
  }

  function bindEvents() {
    el.exitBtn.addEventListener("click", () => {
      if (el.scanBtn.disabled) {
        showNotice("当前仍在扫描，请等待扫描完成后再安全退出。");
        return;
      }
      el.shutdownError.hidden = true;
      el.shutdownError.textContent = "";
      el.shutdownDialog.showModal();
    });

    el.shutdownConfirmBtn.addEventListener("click", requestSafeShutdown);

    el.scanForm.addEventListener("submit", async (evt) => {
      evt.preventDefault();
      await runScan();
    });

    el.groupOverviewContainer.addEventListener("click", (evt) => {
      const targetRow = evt.target.closest("[data-group-name]");
      if (!targetRow) return;
      const groupName = targetRow.dataset.groupName || "";
      const operatorCode = targetRow.dataset.operatorCode || "未分配";
      const isSelected = state.selectedGroupName === groupName
        && state.selectedGroupOperatorCode === operatorCode;
      state.selectedGroupName = isSelected ? null : groupName;
      state.selectedGroupOperatorCode = isSelected ? null : operatorCode;
      renderResults();
    });

    el.clearGroupBtn.addEventListener("click", () => {
      state.selectedGroupName = null;
      state.selectedGroupOperatorCode = null;
      renderResults();
    });

    for (const input of [el.minDurationInput, el.maxDurationInput]) {
      input.addEventListener("input", () => {
        state.durationMinSeconds = el.minDurationInput.value;
        state.durationMaxSeconds = el.maxDurationInput.value;
        scheduleResultsRender();
      });
    }

    el.clearDurationFilterBtn.addEventListener("click", () => {
      resetDetailFilters();
      renderResults();
    });

    for (const btn of [el.filterAllBtn, el.filterOkBtn, el.filterErrBtn]) {
      btn.addEventListener("click", () => {
        state.filterMode = btn.dataset.filter;
        state.detailStatusFilter = state.filterMode === "ok" ? "ok" : "";
        el.detailStatusFilter.value = state.detailStatusFilter;
        syncDetailFilterChips();
        renderResults();
      });
    }

    el.detailStatusFilter.addEventListener("change", () => {
      state.detailStatusFilter = el.detailStatusFilter.value;
      if (state.detailStatusFilter === "") {
        state.filterMode = "all";
      } else if (state.detailStatusFilter === "ok") {
        state.filterMode = "ok";
      } else {
        state.filterMode = "error";
      }
      syncDetailFilterChips();
      renderResults();
    });

    el.detailQcFilter.addEventListener("change", () => {
      state.detailQcFilter = el.detailQcFilter.value;
      renderResults();
    });

    el.detailUploadFilter.addEventListener("change", () => {
      state.detailUploadFilter = el.detailUploadFilter.value;
      renderResults();
    });

    el.clearPathsBtn.addEventListener("click", () => {
      state.paths = [];
      renderPathTags();
    });
    el.pathTags.addEventListener("click", (evt) => {
      const removeBtn = evt.target.closest("[data-remove-path]");
      if (!removeBtn) return;
      state.paths.splice(Number(removeBtn.dataset.removePath), 1);
      renderPathTags();
    });

    el.browseBtn.addEventListener("click", async () => {
      state.dirBrowsePurpose = "scan";
      el.dirConfirmBtn.textContent = "选择当前目录并添加";
      el.dirDialog.showModal();
      const startPath = state.paths[state.paths.length - 1] || "";
      await loadDirectory(startPath, true);
    });

    el.dirDialog.addEventListener("close", () => {
      el.dirDialog.returnValue = "";
    });

    el.dirRootsBtn.addEventListener("click", () => loadDirectory("", false));
    el.dirUpBtn.addEventListener("click", () => loadDirectory(state.dirBrowseParent, false));

    el.dirConfirmBtn.addEventListener("click", async () => {
      if (!state.dirBrowseCurrent) return;
      const picked = state.dirBrowseCurrent;
      el.dirDialog.close("confirm");
      if (state.dirBrowsePurpose === "stats_ingest") {
        const stats = await ensureStatsController();
        await stats.runDirectIngest(picked);
        return;
      }
      addPath(picked);
    });

    bindTabEvents();

    el.deleteDialog.addEventListener("close", () => {
      el.deleteDialog.returnValue = "";
      el.deleteError.hidden = true;
      el.deleteError.textContent = "";
      el.deleteConfirmBtn.disabled = false;
      el.deleteConfirmBtn.textContent = "确认永久删除";
      state.pendingDelete = null;
    });

    el.deleteConfirmBtn.addEventListener("click", handleConfirmDelete);

    el.videoDialog.addEventListener("close", () => {
      videoPlayToken++;
      stopVideoElements();
      el.videoStatus.textContent = "";
    });
  }

  // 不支持 closedby="any" 的浏览器降级轻关闭支持
  function setupDialogLightDismissFallback(dialog) {
    if ("closedBy" in HTMLDialogElement.prototype) return;
    const isOutside = (evt) => {
      const rect = dialog.getBoundingClientRect();
      return evt.clientX < rect.left || evt.clientX > rect.right || evt.clientY < rect.top || evt.clientY > rect.bottom;
    };
    let pressedOutside = false;
    dialog.addEventListener("pointerdown", (evt) => {
      pressedOutside = isOutside(evt);
    });
    dialog.addEventListener("pointerup", (evt) => {
      if (pressedOutside && isOutside(evt)) {
        dialog.close();
      }
    });
  }

  function showError(msg) {
    el.errorBanner.textContent = msg;
    el.errorBanner.hidden = !msg;
  }

  function showNotice(msg) {
    if (noticeTimer) {
      clearTimeout(noticeTimer);
      noticeTimer = null;
    }
    el.statusNotice.textContent = msg;
    el.statusNotice.hidden = !msg;
    if (msg) {
      noticeTimer = setTimeout(() => {
        el.statusNotice.hidden = true;
      }, 4500);
    }
  }

  function splitPaths(raw) {
    return String(raw || "").split(/[;；\r\n]+/).map((p) => p.trim().replace(/^["'`]|["'`]$/g, "")).filter(Boolean);
  }

  function addPath(path) {
    const normalized = String(path || "").trim().replace(/^["'`]|["'`]$/g, "");
    if (!normalized) return;
    if (state.paths.some((p) => p.toLowerCase() === normalized.toLowerCase())) {
      showNotice("该目录已添加。");
      return;
    }
    state.paths.push(normalized);
    renderPathTags();
  }

  function renderPathTags() {
    el.pathTags.replaceChildren();
    el.clearPathsBtn.hidden = state.paths.length === 0;
    if (state.paths.length === 0) {
      const placeholder = document.createElement("span");
      placeholder.className = "path-tags-empty";
      placeholder.textContent = "尚未选择目录，请点击上方「选择目录」添加（支持多次添加多个目录）";
      el.pathTags.appendChild(placeholder);
      return;
    }
    state.paths.forEach((path, index) => {
      const tag = document.createElement("span");
      tag.className = "path-tag";
      const label = document.createElement("span");
      label.className = "path-tag-label";
      label.textContent = path;
      label.title = path;
      const remove = document.createElement("button");
      remove.type = "button";
      remove.className = "path-tag-remove";
      remove.dataset.removePath = String(index);
      remove.setAttribute("aria-label", `删除目录 ${path}`);
      remove.textContent = "×";
      tag.append(label, remove);
      el.pathTags.appendChild(tag);
    });
  }

  async function runScan() {
    const path = state.paths.join(";");
    if (!state.paths.length) {
      showError("请先点击「选择目录」添加至少一个目录路径。");
      return;
    }

    showError("");
    showNotice("");
    renderScanScheduleWarnings(0, []);
    el.scanBtn.disabled = true;
    el.scanBtn.textContent = "扫描中...";
    el.browseBtn.disabled = true;

    try {
      const resp = await fetch("/api/scan", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          path,
          saveToDb: Boolean(el.saveToDbToggle?.checked),
          autoIncludeFail: Boolean(el.autoFailToggle?.checked)
        })
      });
      const data = await resp.json();
      if (!resp.ok) {
        throw new Error(data.error || `请求失败 (${resp.status})`);
      }

      state.scanMetricsCache = null;
      state.scanResult = data;
      state.selectedTopic = data.defaultTopic || (data.availableTopics && data.availableTopics[0]) || "";
      state.overviewSort = { key: "", direction: "" };
      state.selectedGroupName = null;
      state.selectedGroupOperatorCode = null;
      resetDetailFilters();

      renderResults();
      renderScanScheduleWarnings(data.scheduleUncoveredCount || 0, data.scheduleWarnings || []);

      if (data.ingestSummary) {
        const s = data.ingestSummary;
        showNotice(`已入库 ${s.totalScanned} 条（新增 ${s.insertedCount} / 更新 ${s.updatedCount} / 缓存命中 ${s.cacheHitCount}）· ${data.scheduleInfo || ""}`);
        void refreshSavedEpisodeCount();
        if (state.statsLoadedOnce && statsController) {
          void statsController.loadDashboard();
        }
      }
    } catch (err) {
      showError(err.message || "扫描失败");
    } finally {
      el.scanBtn.disabled = false;
      el.scanBtn.textContent = "开始统计";
      el.browseBtn.disabled = false;
    }
  }

  function evalItemMetric(item, selectedTopic) {
    if (item.status !== "ok" && item.status !== "multi_fin") {
      return { isHealthy: false, hasTopic: false, durationNs: 0, frameCount: 0 };
    }
    const topics = item.videoTopics || [];
    if (!selectedTopic) {
      if (topics.length === 0) {
        return { isHealthy: false, hasTopic: false, durationNs: 0, frameCount: 0 };
      }
      return {
        isHealthy: item.status === "ok",
        hasTopic: true,
        durationNs: topics[0].durationNs || 0,
        frameCount: topics[0].frameCount || 0
      };
    }

    const matched = topics.find((t) => t.topic === selectedTopic);
    if (!matched) {
      return { isHealthy: false, hasTopic: false, durationNs: 0, frameCount: 0 };
    }
    return {
      isHealthy: item.status === "ok",
      hasTopic: true,
      durationNs: matched.durationNs || 0,
      frameCount: matched.frameCount || 0
    };
  }

  // 获取单条明细的实际状态键（缺失所选 Topic 时统一按无视频 Topic 处理）
  function getItemStatusKey(item, metric) {
    if (item.status === "ok" && state.selectedTopic && !metric.hasTopic) {
      return "no_video_topic";
    }
    return item.status;
  }

  // 同步明细状态快捷按钮高亮状态
  function syncDetailFilterChips() {
    for (const b of [el.filterAllBtn, el.filterOkBtn, el.filterErrBtn]) {
      b.classList.toggle("is-active", b.dataset.filter === state.filterMode);
    }
  }

  // 重置数据明细的所有过滤与排序条件
  function resetDetailFilters() {
    state.filterMode = "all";
    state.detailStatusFilter = "";
    state.detailQcFilter = "";
    state.detailUploadFilter = "";
    state.detailDurationSort = "";
    state.durationMinSeconds = "";
    state.durationMaxSeconds = "";
    el.detailStatusFilter.value = "";
    el.detailQcFilter.value = "";
    el.detailUploadFilter.value = "";
    el.minDurationInput.value = "";
    el.maxDurationInput.value = "";
    syncDetailFilterChips();
  }

  function isItemAnomaly(item, metric) {
    if (item.status !== "ok") return true;
    if (state.selectedTopic && !metric.hasTopic) return true;
    return false;
  }

  function renderResults() {
    const res = state.scanResult;
    if (!res) return;

    el.summarySection.hidden = false;
    el.emptyState.hidden = true;
    el.groupOverviewContainer.replaceChildren();
    el.detailPanel.hidden = false;
    el.detailTableContainer.replaceChildren();

    let metricsCache = state.scanMetricsCache;
    if (!metricsCache || metricsCache.scanResult !== res || metricsCache.selectedTopic !== state.selectedTopic) {
      let totalItems = 0;
      let totalOk = 0;
      let totalErr = 0;
      let totalDurationNs = 0;
      let totalFrames = 0;

      const groups = res.groups || [];
      const groupMetrics = groups.map((group, groupIndex) => {
        let durationNs = 0;
        let frames = 0;
        let okCount = 0;
        let errCount = 0;
        const operatorMetrics = new Map();
        const evaluated = (group.items || []).map((item) => {
          const metric = evalItemMetric(item, state.selectedTopic);
          const anomaly = isItemAnomaly(item, metric);
          if (metric.hasTopic) {
            durationNs += metric.durationNs;
            frames += metric.frameCount;
          }

          const operatorCode = item.operatorCode || "未分配";
          let operatorMetric = operatorMetrics.get(operatorCode);
          if (!operatorMetric) {
            operatorMetric = {
              operatorCode,
              durationNs: 0,
              passDurationNs: 0,
              failDurationNs: 0,
              totalSize: 0,
              passSize: 0,
              failSize: 0,
              passCount: 0,
              failCount: 0,
              pendingCount: 0,
              okCount: 0,
              errCount: 0,
              itemCount: 0
            };
            operatorMetrics.set(operatorCode, operatorMetric);
          }

          const qcStatus = item.qcInfo?.qcStatus || "pending";
          const fileSize = Number(item.fileSize) || 0;
          const itemDuration = metric.hasTopic ? metric.durationNs : 0;
          operatorMetric.durationNs += itemDuration;
          operatorMetric.totalSize += fileSize;
          operatorMetric.itemCount++;
          if (qcStatus === "pass") {
            operatorMetric.passDurationNs += itemDuration;
            operatorMetric.passSize += fileSize;
            operatorMetric.passCount++;
          } else if (qcStatus === "fail") {
            operatorMetric.failDurationNs += itemDuration;
            operatorMetric.failSize += fileSize;
            operatorMetric.failCount++;
          } else {
            operatorMetric.pendingCount++;
          }

          if (anomaly) {
            errCount++;
            operatorMetric.errCount++;
          } else {
            okCount++;
            operatorMetric.okCount++;
          }
          return { item, metric, anomaly, groupIndex, groupName: group.name };
        });

        // 空分组仍显示一行，采集员标记为未分配。
        if (operatorMetrics.size === 0) {
          operatorMetrics.set("未分配", {
            operatorCode: "未分配",
            durationNs: 0,
            passDurationNs: 0,
            failDurationNs: 0,
            totalSize: 0,
            passSize: 0,
            failSize: 0,
            passCount: 0,
            failCount: 0,
            pendingCount: 0,
            okCount: 0,
            errCount: 0,
            itemCount: 0
          });
        }

        totalItems += evaluated.length;
        totalOk += okCount;
        totalErr += errCount;
        totalDurationNs += durationNs;
        totalFrames += frames;

        return {
          groupIndex,
          group,
          durationNs,
          frames,
          okCount,
          errCount,
          operatorMetrics: [...operatorMetrics.values()],
          evaluated
        };
      });

      const allEntries = groupMetrics.flatMap((groupMetric) => groupMetric.evaluated);
      const entriesByGroupOperator = new Map();
      for (const entry of allEntries) {
        const key = JSON.stringify([entry.groupName, entry.item.operatorCode || "未分配"]);
        let entries = entriesByGroupOperator.get(key);
        if (!entries) {
          entries = [];
          entriesByGroupOperator.set(key, entries);
        }
        entries.push(entry);
      }

      metricsCache = {
        scanResult: res,
        selectedTopic: state.selectedTopic,
        totalItems,
        totalOk,
        totalErr,
        totalDurationNs,
        totalFrames,
        groupMetrics,
        allEntries,
        entriesByGroupOperator
      };
      state.scanMetricsCache = metricsCache;
    }

    const {
      totalItems,
      totalOk,
      totalErr,
      totalDurationNs,
      totalFrames,
      groupMetrics
    } = metricsCache;

    el.sumDurationMain.textContent = formatHMS(totalDurationNs);
    const totalSec = totalDurationNs / 1e9;
    el.sumDurationSub.textContent = `${(totalSec / 60).toFixed(1)} 分 · ${Math.round(totalSec)} 秒`;
    el.sumLevelText.textContent = `${LEVEL_LABELS[res.level] || res.level} · ${groups.length} 组`;
    const modeLabel = res.workers <= 1 ? "顺序" : `并发 ${res.workers}`;
    el.sumScanMeta.textContent = `${res.elapsedMs} ms · ${modeLabel}`;
    el.sumOkCount.textContent = `${totalOk} / ${totalItems}`;
    el.sumFramesText.textContent = `${totalFrames.toLocaleString()} 帧`;
    el.sumErrCount.textContent = String(totalErr);
    el.sumErrHint.textContent = totalErr > 0 ? "点明细“异常”筛选" : "全部正常";
    el.anomalyCard.classList.toggle("has-anomaly", totalErr > 0);

    if ((res.level === "root" || res.level === "multi") && groupMetrics.length > 0) {
      el.groupOverviewContainer.appendChild(buildGroupOverview(groupMetrics));
    }

    const minSeconds = parseDurationBound(state.durationMinSeconds);
    const maxSeconds = parseDurationBound(state.durationMaxSeconds);
    const allEntries = state.selectedGroupName === null
      ? metricsCache.allEntries
      : metricsCache.entriesByGroupOperator.get(JSON.stringify([
        state.selectedGroupName,
        state.selectedGroupOperatorCode || "未分配"
      ])) || [];

    const detailOkCount = allEntries.filter((entry) => !entry.anomaly).length;
    const detailErrCount = allEntries.length - detailOkCount;
    el.countAll.textContent = String(allEntries.length);
    el.countOk.textContent = String(detailOkCount);
    el.countErr.textContent = String(detailErrCount);

    if (state.selectedGroupName !== null) {
      el.detailHeadingText.textContent = `分组明细：${state.selectedGroupName} · ${state.selectedGroupOperatorCode}`;
      el.clearGroupBtn.hidden = false;
    } else {
      el.detailHeadingText.textContent = "数据明细";
      el.clearGroupBtn.hidden = true;
    }

    const filteredEntries = allEntries.filter((entry) => {
      if (state.detailStatusFilter === "ok") {
        if (entry.anomaly) return false;
      } else if (state.detailStatusFilter !== "") {
        if (getItemStatusKey(entry.item, entry.metric) !== state.detailStatusFilter) return false;
      } else {
        if (state.filterMode === "ok" && entry.anomaly) return false;
        if (state.filterMode === "error" && !entry.anomaly) return false;
      }

      const qcStatus = entry.item.qcInfo?.qcStatus || "pending";
      if (state.detailQcFilter && qcStatus !== state.detailQcFilter) return false;

      const uploaded = Boolean(entry.item.qcInfo?.uploaded);
      if (state.detailUploadFilter === "yes" && !uploaded) return false;
      if (state.detailUploadFilter === "no" && uploaded) return false;

      if (minSeconds !== null || maxSeconds !== null) {
        if (!entry.metric.hasTopic) return false;
        const seconds = entry.metric.durationNs / 1e9;
        if (minSeconds !== null && seconds < minSeconds) return false;
        if (maxSeconds !== null && seconds > maxSeconds) return false;
      }
      return true;
    });
    if (filteredEntries.length !== allEntries.length) {
      el.detailHeadingText.textContent += `（筛选 ${filteredEntries.length} / ${allEntries.length} 条）`;
    }
    const orderedEntries = sortByDuration(
      filteredEntries,
      (entry) => (entry.metric.hasTopic ? entry.metric.durationNs : -1),
      state.detailDurationSort
    );

    if (orderedEntries.length === 0) {
      const note = document.createElement("p");
      note.className = "results-empty-note";
      note.textContent = "当前筛选条件下无匹配数据。";
      el.detailTableContainer.appendChild(note);
      return;
    }

    el.detailTableContainer.appendChild(buildResultsTable(orderedEntries));
  }

  function sortByDuration(entries, getDuration, direction) {
    if (direction !== "ascending" && direction !== "descending") return entries;
    const factor = direction === "ascending" ? 1 : -1;
    return [...entries].sort((left, right) => {
      const leftDuration = getDuration(left);
      const rightDuration = getDuration(right);
      if (leftDuration === rightDuration) return 0;
      const comparison = leftDuration > rightDuration ? 1 : -1;
      return factor * comparison;
    });
  }

  function parseDurationBound(value) {
    const normalized = String(value ?? "").trim();
    if (!normalized) return null;
    const parsed = Number(normalized);
    return Number.isFinite(parsed) && parsed >= 0 ? parsed : null;
  }

  function createTableCell(row, label, className = "") {
    const cell = document.createElement("td");
    cell.dataset.label = label;
    if (className) cell.className = className;
    row.appendChild(cell);
    return cell;
  }

  function createPlainHeaderCell(label, className = "") {
    const th = document.createElement("th");
    th.scope = "col";
    if (className) th.className = className;
    th.textContent = label;
    return th;
  }

  function createSortableHeaderCell(label, className, tableId, sortDirection, sortKey = "") {
    const th = document.createElement("th");
    th.scope = "col";
    if (className) th.className = className;
    th.dataset.type = "number";
    if (sortKey) th.dataset.sortKey = sortKey;
    if (sortDirection === "ascending" || sortDirection === "descending") {
      th.setAttribute("aria-sort", sortDirection);
    }

    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "sort-btn";
    btn.setAttribute("commandfor", tableId);
    btn.setAttribute("command", "--sort");
    btn.setAttribute("aria-description", "可排序");
    btn.textContent = label;

    const icon = document.createElement("span");
    icon.className = "sort-indicator";
    icon.setAttribute("aria-hidden", "true");
    btn.appendChild(icon);

    th.appendChild(btn);
    return th;
  }

  function attachTableSortBehavior(table, sortStateKey) {
    table.addEventListener("command", (evt) => {
      if (evt.command === "--sort" && evt.source) {
        sortTableByButton(table, evt.source, sortStateKey);
      }
    });
    // 仅在不支持 Invoker Commands 的浏览器中注册降级 click 监听，避免排序执行两次
    if (!("commandForElement" in HTMLButtonElement.prototype)) {
      for (const btn of table.tHead.querySelectorAll('button[command="--sort"]')) {
        btn.addEventListener("click", () => sortTableByButton(table, btn, sortStateKey));
      }
    }
  }

  function sortTableByButton(table, button, sortStateKey) {
    const th = button.closest("th");
    const tbody = table.tBodies[0];
    if (!th || !tbody) return;

    const direction = th.getAttribute("aria-sort") === "ascending" ? "descending" : "ascending";
    if (typeof state[sortStateKey] === "object" && state[sortStateKey] !== null) {
      state[sortStateKey] = { key: th.dataset.sortKey || "", direction };
    } else {
      state[sortStateKey] = direction;
    }

    for (const header of table.tHead.rows[0].cells) {
      header.removeAttribute("aria-sort");
    }
    th.setAttribute("aria-sort", direction);

    const colIdx = th.cellIndex;
    const isNum = th.dataset.type === "number";
    const factor = direction === "ascending" ? 1 : -1;
    const keyed = [...tbody.rows].map((row) => {
      const cell = row.cells[colIdx];
      const raw = cell.dataset.value ?? cell.textContent.trim();
      return { row, val: isNum ? Number(raw) : raw };
    });
    keyed.sort((a, b) => {
      if (isNum) {
        if (a.val === b.val) return 0;
        return factor * (a.val > b.val ? 1 : -1);
      }
      return factor * collator.compare(a.val, b.val);
    });
    const orderedRows = keyed.map((entry) => entry.row);

    const applyOrder = () => {
      const move = Object.hasOwn(Element.prototype, "moveBefore")
        ? (node) => tbody.moveBefore(node, null)
        : (node) => tbody.append(node);
      for (const row of orderedRows) move(row);
    };

    if (orderedRows.length <= 200 && table.startViewTransition) {
      table.startViewTransition(applyOrder);
    } else {
      applyOrder();
    }

    if (document.activeElement !== button) {
      button.focus({ preventScroll: true });
    }
    const colLabel = button.textContent.trim();
    const dirLabel = direction === "ascending" ? "升序" : "降序";
    el.sortStatus.textContent = `已按${colLabel}${dirLabel}排列，共 ${orderedRows.length} 行`;
  }

  function buildGroupOverview(groupMetrics) {
    const section = document.createElement("section");
    section.className = "group-overview";
    section.setAttribute("aria-label", "分组与采集员汇总");

    const summaries = new Map();
    for (const groupMetric of groupMetrics) {
      for (const operatorMetric of groupMetric.operatorMetrics) {
        const key = JSON.stringify([groupMetric.group.name, operatorMetric.operatorCode]);
        let summary = summaries.get(key);
        if (!summary) {
          summary = {
            groupName: groupMetric.group.name,
            operatorCode: operatorMetric.operatorCode,
            durationNs: 0,
            passDurationNs: 0,
            failDurationNs: 0,
            totalSize: 0,
            passSize: 0,
            failSize: 0,
            passCount: 0,
            failCount: 0,
            pendingCount: 0,
            okCount: 0,
            errCount: 0,
            itemCount: 0
          };
          summaries.set(key, summary);
        }
        summary.durationNs += operatorMetric.durationNs;
        summary.passDurationNs += operatorMetric.passDurationNs;
        summary.failDurationNs += operatorMetric.failDurationNs;
        summary.totalSize += operatorMetric.totalSize;
        summary.passSize += operatorMetric.passSize;
        summary.failSize += operatorMetric.failSize;
        summary.passCount += operatorMetric.passCount;
        summary.failCount += operatorMetric.failCount;
        summary.pendingCount += operatorMetric.pendingCount;
        summary.okCount += operatorMetric.okCount;
        summary.errCount += operatorMetric.errCount;
        summary.itemCount += operatorMetric.itemCount;
      }
    }

    const overviewSortKey = state.overviewSort?.key || "";
    const overviewSortDir = state.overviewSort?.direction || "";
    const calcGroupPassRate = (entry) => {
      const inspected = entry.passCount + entry.failCount;
      return inspected > 0 ? (entry.passCount * 100) / inspected : -1;
    };
    const orderedGroups = sortByDuration(
      [...summaries.values()],
      overviewSortKey === "passRate" ? calcGroupPassRate : (entry) => entry.durationNs,
      overviewSortDir
    );

    const headerBar = document.createElement("div");
    headerBar.className = "overview-header";
    const heading = document.createElement("div");
    heading.className = "results-section-heading";
    heading.textContent = `分组汇总（${orderedGroups.length} 组）`;
    const hint = document.createElement("span");
    hint.className = "overview-hint";
    hint.textContent = "点击分组下钻明细 · 合格率按已质检条数计算（不含待质检）";
    headerBar.append(heading, hint);
    section.appendChild(headerBar);

    const wrapper = document.createElement("div");
    wrapper.className = "table-wrapper result-table-wrapper overview-table-wrapper";
    wrapper.tabIndex = 0;
    wrapper.setAttribute("role", "region");
    wrapper.setAttribute("aria-labelledby", "overviewCaption");

    const table = document.createElement("table");
    table.id = "overviewTable";
    table.className = "result-table overview-table";

    const caption = document.createElement("caption");
    caption.id = "overviewCaption";
    caption.className = "visually-hidden";
    caption.textContent = "按分组和采集员汇总";
    table.appendChild(caption);

    const thead = document.createElement("thead");
    const headRow = document.createElement("tr");
    headRow.append(
      createPlainHeaderCell("分组", "overview-name"),
      createPlainHeaderCell("采集员", "overview-operator"),
      createSortableHeaderCell("合格率", "overview-pass-rate", "overviewTable", overviewSortKey === "passRate" ? overviewSortDir : "", "passRate"),
      createSortableHeaderCell("累计时长", "overview-duration", "overviewTable", overviewSortKey === "duration" ? overviewSortDir : "", "duration"),
      createPlainHeaderCell("总大小", "overview-size"),
      createPlainHeaderCell("正常 / 总数", "overview-count"),
      createPlainHeaderCell("异常", "overview-error")
    );
    thead.appendChild(headRow);
    table.appendChild(thead);

    const tbody = document.createElement("tbody");
    for (const entry of orderedGroups) {
      const row = document.createElement("tr");
      const isSelected = state.selectedGroupName === entry.groupName
        && state.selectedGroupOperatorCode === entry.operatorCode;
      row.className = "overview-row";
      row.dataset.groupName = entry.groupName;
      row.dataset.operatorCode = entry.operatorCode;
      row.classList.toggle("is-selected-group", isSelected);

      const nameCell = createTableCell(row, "分组", "mono single-line overview-name");
      const groupButton = document.createElement("button");
      groupButton.type = "button";
      groupButton.className = "group-select-btn";
      groupButton.setAttribute("aria-pressed", String(isSelected));
      groupButton.textContent = entry.groupName;
      groupButton.title = `点击查看 ${entry.groupName} · ${entry.operatorCode} 的明细`;
      nameCell.appendChild(groupButton);

      const operatorCell = createTableCell(row, "采集员", "mono single-line overview-operator");
      const operatorTag = document.createElement("span");
      operatorTag.className = entry.operatorCode === "未分配"
        ? "overview-operator-tag is-unassigned"
        : "overview-operator-tag";
      operatorTag.textContent = entry.operatorCode;
      operatorCell.appendChild(operatorTag);

      const inspectedCount = entry.passCount + entry.failCount;
      const passRate = inspectedCount > 0 ? (entry.passCount * 100) / inspectedCount : null;
      const inspectedDur = entry.passDurationNs + entry.failDurationNs;
      const durRateText = inspectedDur > 0 ? `${((entry.passDurationNs * 100) / inspectedDur).toFixed(1)}%` : "-";
      const rateCell = createTableCell(row, "合格率", "tabular overview-pass-rate overview-rate-cell");
      rateCell.dataset.value = passRate === null ? "-1" : passRate.toFixed(4);
      const rateWrap = document.createElement("div");
      rateWrap.className = "overview-rate-wrap";
      const rateMain = document.createElement("strong");
      rateMain.className = "overview-rate-value";
      if (passRate === null) {
        rateMain.classList.add("is-empty");
        rateMain.textContent = "-";
      } else {
        if (passRate >= 90) rateMain.classList.add("is-high");
        else if (passRate >= 60) rateMain.classList.add("is-mid");
        else rateMain.classList.add("is-low");
        rateMain.textContent = `${passRate.toFixed(1)}%`;
      }
      const rateSub = document.createElement("span");
      rateSub.className = "overview-rate-sub";
      if (inspectedCount > 0) {
        rateSub.textContent = entry.pendingCount > 0
          ? `合${entry.passCount} / 错${entry.failCount} · 待${entry.pendingCount}`
          : `合${entry.passCount} / 错${entry.failCount}`;
      } else {
        rateSub.textContent = entry.pendingCount > 0 ? `待检 ${entry.pendingCount}` : "无数据";
      }
      rateWrap.append(rateMain, rateSub);
      rateCell.appendChild(rateWrap);
      rateCell.title = passRate === null
        ? `暂无已质检数据（待质检 ${entry.pendingCount} 条）`
        : `已质检合格率（按条数）: ${entry.passCount} / ${inspectedCount} = ${passRate.toFixed(1)}%（待质检 ${entry.pendingCount} 条不计入；按主视频时长合格率: ${durRateText}）`;

      const durationCell = createTableCell(row, "累计时长", "tabular mono duration-cell overview-duration overview-breakdown-cell");
      durationCell.dataset.value = String(entry.durationNs);
      appendOverviewBreakdown(durationCell, [
        { label: "合格", value: formatHMS(entry.passDurationNs), kind: "pass", isZero: entry.passDurationNs === 0 },
        { label: "不合格", value: formatHMS(entry.failDurationNs), kind: "fail", isZero: entry.failDurationNs === 0 },
        { label: "合计", value: formatHMS(entry.durationNs), kind: "total", isZero: entry.durationNs === 0 }
      ]);
      durationCell.title = "待质检数据不计入合格/不合格，计入合计";

      const sizeCell = createTableCell(row, "总大小", "tabular count-cell overview-size overview-breakdown-cell");
      appendOverviewBreakdown(sizeCell, [
        { label: "合格", value: formatBytes(entry.passSize), kind: "pass", isZero: entry.passSize === 0 },
        { label: "不合格", value: formatBytes(entry.failSize), kind: "fail", isZero: entry.failSize === 0 },
        { label: "合计", value: formatBytes(entry.totalSize), kind: "total", isZero: entry.totalSize === 0 }
      ]);
      sizeCell.title = "待质检数据不计入合格/不合格，计入合计";

      const countCell = createTableCell(row, "正常 / 总数", "tabular count-cell overview-count");
      countCell.textContent = `${entry.okCount} / ${entry.itemCount}`;

      const errorCell = createTableCell(row, "异常", "tabular count-cell overview-error");
      errorCell.textContent = String(entry.errCount);
      if (entry.errCount > 0) errorCell.classList.add("text-error");

      tbody.appendChild(row);
    }
    table.appendChild(tbody);
    attachTableSortBehavior(table, "overviewSort");
    wrapper.appendChild(table);
    section.appendChild(wrapper);
    return section;
  }

  // 将汇总拆分项渲染为紧凑右对齐网格，区分合格、不合格与合计的视觉层级。
  function appendOverviewBreakdown(cell, lines) {
    const list = document.createElement("div");
    list.className = "overview-breakdown-list";
    for (const item of lines) {
      const line = document.createElement("div");
      line.className = `overview-breakdown-line is-${item.kind}`;
      if (item.isZero) line.classList.add("is-zero");
      const labelNode = document.createElement("span");
      labelNode.className = "overview-breakdown-label";
      labelNode.textContent = item.label;
      const valueNode = document.createElement("span");
      valueNode.className = "overview-breakdown-value";
      valueNode.textContent = item.value;
      line.append(labelNode, valueNode);
      list.appendChild(line);
    }
    cell.appendChild(list);
  }

  function buildResultsTable(entries) {
    const wrapper = document.createElement("div");
    wrapper.className = "table-wrapper result-table-wrapper episodes-table-wrapper";
    wrapper.tabIndex = 0;
    wrapper.setAttribute("role", "region");
    wrapper.setAttribute("aria-labelledby", "detailCaption");

    const table = document.createElement("table");
    table.id = "detailTable";
    table.className = "result-table detail-table";

    const caption = document.createElement("caption");
    caption.id = "detailCaption";
    caption.className = "visually-hidden";
    caption.textContent = "MCAP 数据明细";
    table.appendChild(caption);

    const thead = document.createElement("thead");
    const headRow = document.createElement("tr");
    headRow.append(
      createPlainHeaderCell("分组", "col-group"),
      createPlainHeaderCell("数据目录", "col-name"),
      createPlainHeaderCell("状态", "col-status"),
      createPlainHeaderCell("质检与上传", "col-qc"),
      createSortableHeaderCell("时长", "col-dur", "detailTable", state.detailDurationSort),
      createPlainHeaderCell("帧数", "col-frames"),
      createPlainHeaderCell("大小", "col-size"),
      createPlainHeaderCell("Topic / 文件说明", "col-note"),
      createPlainHeaderCell("操作", "col-actions")
    );
    thead.appendChild(headRow);
    table.appendChild(thead);

    const tbody = document.createElement("tbody");
    for (const entry of entries) {
      const { item, metric, groupIndex, groupName } = entry;
      const row = document.createElement("tr");
      row.className = "result-row";

      const groupCell = createTableCell(row, "分组", "mono col-group");
      const groupSpan = document.createElement("span");
      groupSpan.className = "single-line";
      groupSpan.textContent = groupName || "-";
      groupSpan.title = groupName || "";
      groupCell.appendChild(groupSpan);

      const nameCell = createTableCell(row, "数据目录", "mono col-name");
      const nameText = document.createElement("span");
      nameText.className = "single-line result-item-name";
      nameText.textContent = item.name;
      nameText.title = item.path;
      nameCell.appendChild(nameText);

      const statusCell = createTableCell(row, "状态", "col-status");
      const statusGroup = document.createElement("div");
      statusGroup.className = "badge-group";
      const badge = document.createElement("span");
      const statusKey = getItemStatusKey(item, metric);
      const statusText = statusKey === "no_video_topic" && item.status === "ok"
        ? "缺失所选 Topic"
        : (STATUS_LABELS[statusKey] || statusKey);
      badge.className = `status-badge status-${statusKey}`;
      badge.textContent = statusText;
      statusGroup.appendChild(badge);
      if (item.operatorCode) {
        const opTag = document.createElement("span");
        opTag.className = "source-tag";
        opTag.textContent = item.operatorCode;
        opTag.title = `归属来源: ${OP_SOURCE_LABELS[item.operatorSource] || item.operatorSource || "-"}`;
        statusGroup.appendChild(opTag);
      }
      if (item.scheduleUncovered) {
        const warnTag = document.createElement("span");
        warnTag.className = "warn-tag";
        warnTag.textContent = "超排班时段";
        warnTag.title = item.scheduleWarning || "操作时间未落入排班时间范围";
        statusGroup.appendChild(warnTag);
      }
      statusCell.appendChild(statusGroup);

      const qcCell = createTableCell(row, "质检与上传", "col-qc");
      const qcGroup = document.createElement("div");
      qcGroup.className = "badge-group";
      const qcStatus = item.qcInfo?.qcStatus || "pending";
      const qcSpan = document.createElement("span");
      qcSpan.className = `qc-badge qc-${qcStatus}`;
      qcSpan.textContent = QC_LABELS[qcStatus] || qcStatus;
      if (item.qcInfo?.qcStatusSource) {
        qcSpan.title = `判定来源: ${item.qcInfo.qcStatusSource}`;
      }
      qcGroup.appendChild(qcSpan);
      if (Boolean(item.qcInfo?.uploaded)) {
        const upTag = document.createElement("span");
        upTag.className = "upload-tag";
        upTag.textContent = "已上传";
        if (item.qcInfo?.uploadCompletedAt) {
          upTag.title = `上传完成: ${item.qcInfo.uploadCompletedAt}`;
        }
        qcGroup.appendChild(upTag);
      }
      qcCell.appendChild(qcGroup);

      const durationCell = createTableCell(row, "时长", "tabular mono duration-cell col-dur");
      durationCell.dataset.value = String(metric.hasTopic ? metric.durationNs : -1);
      durationCell.textContent = metric.hasTopic ? `${(metric.durationNs / 1e9).toFixed(1)}s` : "-";

      const framesCell = createTableCell(row, "帧数", "tabular count-cell col-frames");
      framesCell.textContent = metric.hasTopic ? metric.frameCount.toLocaleString() : "-";

      const sizeCell = createTableCell(row, "大小", "tabular count-cell col-size");
      sizeCell.textContent = item.fileSize > 0 ? formatBytes(item.fileSize) : "-";

      const noteCell = createTableCell(row, "Topic / 文件说明", "topic-note-cell col-note");
      const topics = item.videoTopics || [];
      const topicSummary = topics.map((topic) => {
        const seconds = (topic.durationNs || 0) / 1e9;
        return `${topic.topic} ${seconds.toFixed(1)}s / ${(topic.frameCount || 0).toLocaleString()}帧`;
      }).join("；");
      const noteText = item.errorMessage || (item.finFiles && item.finFiles.join(", ")) || "-";

      const topicLine = document.createElement("span");
      topicLine.className = "single-line topic-line";
      topicLine.textContent = topicSummary || "-";
      topicLine.title = topicSummary;
      noteCell.appendChild(topicLine);

      const topicActions = document.createElement("div");
      topicActions.className = "topic-play-actions";
      for (const topic of topics) {
        if (!isPlayableTopic(topic.topic)) continue;
        const playButton = document.createElement("button");
        playButton.type = "button";
        playButton.className = "topic-play-btn";
        playButton.textContent = `▶ ${shortTopicName(topic.topic)}`;
        playButton.title = `播放 ${topic.topic}`;
        playButton.addEventListener("click", () => playItemTopic(item, topic.topic));
        topicActions.appendChild(playButton);
      }
      if (topicActions.childElementCount > 0) noteCell.appendChild(topicActions);

      const fileLine = document.createElement("span");
      fileLine.className = "single-line file-line";
      fileLine.textContent = noteText;
      fileLine.title = noteText;
      noteCell.appendChild(fileLine);

      const actionsCell = createTableCell(row, "操作", "col-actions");
      const actions = document.createElement("div");
      actions.className = "row-actions";

      const openButton = document.createElement("button");
      openButton.type = "button";
      openButton.className = "action-btn";
      openButton.textContent = "打开";
      openButton.title = "打开数据目录";
      openButton.addEventListener("click", () => openItemFolder(item, openButton));

      const deleteButton = document.createElement("button");
      deleteButton.type = "button";
      deleteButton.className = "action-btn action-btn-danger";
      deleteButton.textContent = "删除";
      deleteButton.title = "永久删除数据目录";
      deleteButton.addEventListener("click", () => requestDeleteItem(groupIndex, item));

      actions.append(openButton, deleteButton);
      actionsCell.appendChild(actions);
      tbody.appendChild(row);
    }

    table.appendChild(tbody);
    attachTableSortBehavior(table, "detailDurationSort");
    wrapper.appendChild(table);
    return wrapper;
  }

  function isPlayableTopic(topic) {
    return !String(topic || "").toLowerCase().includes("image_rect_raw");
  }

  function shortTopicName(topic) {
    const lower = topic.toLowerCase();
    if (lower === "/cam_head_f/stereo_color_l/video" || lower.includes("stereo_color_l") || lower.includes("left_color") || lower.includes("left_eye")) return "左眼";
    if (lower === "/cam_head_f/stereo_color_r/video" || lower.includes("stereo_color_r") || lower.includes("right_color") || lower.includes("right_eye")) return "右眼";
    if (lower === "/cam_arm_l/color/video" || lower.includes("cam_arm_l") || lower.includes("left_arm")) return "左手";
    if (lower === "/cam_arm_r/color/video" || lower.includes("cam_arm_r") || lower.includes("right_arm")) return "右手";
    if (lower.includes("head")) return "头部";
    return topic.split("/").filter(Boolean).slice(-2).join("/");
  }

  async function requestSafeShutdown() {
    if (state.shutdownInProgress) return;
    if (el.scanBtn.disabled) {
      el.shutdownDialog.close();
      showNotice("当前仍在扫描，请等待扫描完成后再安全退出。");
      return;
    }

    state.shutdownInProgress = true;
    el.shutdownConfirmBtn.disabled = true;
    el.shutdownConfirmBtn.textContent = "正在安全退出…";
    el.shutdownError.hidden = true;
    el.shutdownError.textContent = "";

    // 先释放正在播放的视频请求，避免退出时仍有媒体连接占用服务。
    if (el.videoDialog.open) {
      el.videoDialog.close();
    } else {
      stopVideoElements();
    }

    try {
      const resp = await fetch("/api/shutdown", {
        method: "POST",
        headers: { "Accept": "application/json" },
        cache: "no-store"
      });
      const data = await resp.json().catch(() => ({}));
      if (!resp.ok) {
        throw new Error(data.error || `安全退出失败 (${resp.status})`);
      }

      el.shutdownDialog.close();
      el.shutdownOverlay.hidden = false;
      document.body.classList.add("is-shutdown");
    } catch (err) {
      state.shutdownInProgress = false;
      el.shutdownConfirmBtn.disabled = false;
      el.shutdownConfirmBtn.textContent = "安全退出";
      el.shutdownError.textContent = err.message || "安全退出失败，请检查本机服务状态。";
      el.shutdownError.hidden = false;
    }
  }

  function stopVideoElements() {
    el.videoImage.onload = null;
    el.videoImage.onerror = null;
    el.videoImage.removeAttribute("src");
    el.videoImage.hidden = true;

    el.videoPlayer.onloadeddata = null;
    el.videoPlayer.onplaying = null;
    el.videoPlayer.onerror = null;
    el.videoPlayer.pause();
    el.videoPlayer.removeAttribute("src");
    el.videoPlayer.load();
    el.videoPlayer.hidden = true;
  }

  async function playItemTopic(item, topic) {
    const finFiles = Array.isArray(item.finFiles) ? item.finFiles : [];
    if (finFiles.length === 0) {
      showError("该目录没有可播放的 FIN.mcap 文件。");
      return;
    }
    const fileName = finFiles.find((name) => name === "FIN.mcap") || finFiles[0];
    const filePath = item.path.replace(/[\\/]+$/, "") + (item.path.includes("\\") ? "\\" : "/") + fileName;
    const baseQuery = `file=${encodeURIComponent(filePath)}&topic=${encodeURIComponent(topic)}`;

    const token = ++videoPlayToken;
    stopVideoElements();
    el.videoTitle.textContent = `${shortTopicName(topic)} · ${item.name}`;
    el.videoStatus.textContent = "正在探测 MCAP 视频格式…";
    if (!el.videoDialog.open) {
      el.videoDialog.showModal();
    }

    try {
      const resp = await fetch(`/api/video/probe?${baseQuery}`);
      const data = await resp.json().catch(() => ({}));
      if (token !== videoPlayToken) return;
      if (!resp.ok) {
        el.videoStatus.textContent = data.error || `视频探测失败 (${resp.status})`;
        return;
      }

      if (data.mode === "mp4") {
        const canPlayH265 = Boolean(
          el.videoPlayer.canPlayType('video/mp4; codecs="hvc1.1.6.L93.B0"') ||
          el.videoPlayer.canPlayType('video/mp4; codecs="hev1.1.6.L93.B0"')
        );
        let useTranscode = data.codec === "h265" && !canPlayH265 && Boolean(data.ffmpegAvailable);
        let retriedTranscode = useTranscode;

        const startMP4 = () => {
          const playUrl = useTranscode
            ? `/api/video/play?${baseQuery}&transcode=h264`
            : `/api/video/play?${baseQuery}`;
          el.videoImage.hidden = true;
          el.videoPlayer.hidden = false;
          el.videoStatus.textContent = useTranscode
            ? "浏览器不支持原生 H.265，正在转码为 H.264 播放…"
            : `正在加载 ${String(data.codec || "MP4").toUpperCase()} 视频…`;
          el.videoPlayer.onloadeddata = () => {
            if (token !== videoPlayToken) return;
            el.videoStatus.textContent = `正在播放：${topic} (${String(data.codec || "mp4").toUpperCase()})`;
          };
          el.videoPlayer.onplaying = () => {
            if (token !== videoPlayToken) return;
            el.videoStatus.textContent = `正在播放：${topic} (${String(data.codec || "mp4").toUpperCase()})`;
          };
          el.videoPlayer.onerror = () => {
            if (token !== videoPlayToken) return;
            if (data.codec === "h265" && !retriedTranscode && data.ffmpegAvailable) {
              retriedTranscode = true;
              useTranscode = true;
              startMP4();
              return;
            }
            el.videoStatus.textContent = data.codec === "h265" && !data.ffmpegAvailable
              ? "当前浏览器不支持 H.265/HEVC 硬解，且本机未检测到 ffmpeg 转码。"
              : `视频播放失败（schema: ${data.schema || "未知"}, codec: ${data.codec || "未知"}）。`;
          };
          el.videoPlayer.src = playUrl;
          el.videoPlayer.play().catch(() => {});
        };

        startMP4();
        return;
      }

      el.videoPlayer.hidden = true;
      el.videoImage.hidden = false;
      el.videoStatus.textContent = "正在读取 MCAP 图像流…";
      el.videoImage.onload = () => {
        if (token !== videoPlayToken) return;
        el.videoStatus.textContent = `正在播放：${topic} (${String(data.codec || "image").toUpperCase()})`;
      };
      el.videoImage.onerror = () => {
        if (token !== videoPlayToken) return;
        el.videoStatus.textContent = `图像流读取失败（schema: ${data.schema || "未知"}, encoding: ${data.encoding || "未知"}）。`;
      };
      el.videoImage.src = `/api/video/play?${baseQuery}`;
    } catch (err) {
      if (token !== videoPlayToken) return;
      el.videoStatus.textContent = err.message || "视频探测请求失败";
    }
  }

  async function openItemFolder(item, triggerBtn) {
    showError("");
    const origText = triggerBtn.textContent;
    triggerBtn.disabled = true;
    try {
      const resp = await fetch("/api/fs/open", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ path: item.path })
      });
      const data = await resp.json();
      if (!resp.ok) {
        throw new Error(data.error || "打开文件夹失败");
      }
      showNotice(`已打开文件夹：${item.name}`);
    } catch (err) {
      showError(err.message || "打开文件夹失败");
    } finally {
      triggerBtn.disabled = false;
      triggerBtn.textContent = origText;
    }
  }

  function requestDeleteItem(groupIndex, item) {
    if (!state.scanResult) return;
    state.pendingDelete = {
      groupIndex,
      path: item.path,
      name: item.name
    };
    el.deleteItemName.textContent = item.name;
    el.deleteItemPath.textContent = item.path;
    const sizeText = item.fileSize > 0 ? formatBytes(item.fileSize) : "无 FIN 文件";
    const statusText = STATUS_LABELS[item.status] || item.status;
    el.deleteItemInfo.textContent = `${statusText} · ${sizeText}`;
    el.deleteError.hidden = true;
    el.deleteError.textContent = "";
    el.deleteConfirmBtn.disabled = false;
    el.deleteConfirmBtn.textContent = "确认永久删除";
    el.deleteDialog.showModal();
  }

  async function handleConfirmDelete() {
    if (!state.pendingDelete || !state.scanResult) return;
    const { groupIndex, path, name } = state.pendingDelete;

    el.deleteError.hidden = true;
    el.deleteConfirmBtn.disabled = true;
    el.deleteConfirmBtn.textContent = "删除中...";

    try {
      const resp = await fetch("/api/fs/delete", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          path,
          rootPath: state.scanResult.groups[groupIndex]?.rootPath || state.scanResult.rootPath,
          level: state.scanResult.groups[groupIndex]?.level || state.scanResult.level
        })
      });
      const data = await resp.json();
      if (!resp.ok) {
        throw new Error(data.error || `删除失败 (${resp.status})`);
      }

      const group = state.scanResult.groups[groupIndex];
      if (group && Array.isArray(group.items)) {
        group.items = group.items.filter((it) => it.path !== path);
        if (group.items.length === 0) {
          group.isEmpty = true;
        }
      }
      state.scanMetricsCache = null;
      el.deleteDialog.close("deleted");
      renderResults();
      showNotice(`已从磁盘永久删除：${name}`);
    } catch (err) {
      el.deleteError.textContent = err.message || "删除失败";
      el.deleteError.hidden = false;
      el.deleteConfirmBtn.disabled = false;
      el.deleteConfirmBtn.textContent = "确认永久删除";
    }
  }

  async function loadDirectory(targetPath, fallbackToRootOnError) {
    el.dirError.hidden = true;
    try {
      const url = `/api/fs/list?path=${encodeURIComponent(targetPath || "")}`;
      const resp = await fetch(url);
      const data = await resp.json();
      if (!resp.ok) {
        if (fallbackToRootOnError && targetPath) {
          await loadDirectory("", false);
          return;
        }
        throw new Error(data.error || "读取目录失败");
      }

      state.dirBrowseCurrent = data.currentPath || "";
      state.dirBrowseParent = data.parentPath || "";
      state.dirBrowseIsRoot = Boolean(data.isRootList);

      el.dirCurrentPath.textContent = data.isRootList ? "盘符 / 根入口" : data.currentPath;
      el.dirUpBtn.disabled = Boolean(data.isRootList);
      el.dirConfirmBtn.disabled = Boolean(data.isRootList || !data.currentPath);

      renderDirList(data.entries || []);
    } catch (err) {
      el.dirError.textContent = err.message || "目录读取失败";
      el.dirError.hidden = false;
    }
  }

  function renderDirList(entries) {
    el.dirList.replaceChildren();
    if (entries.length === 0) {
      const li = document.createElement("li");
      li.className = "dir-empty-msg";
      li.textContent = "该目录下无子目录";
      el.dirList.appendChild(li);
      return;
    }

    for (const entry of entries) {
      const li = document.createElement("li");
      const btn = document.createElement("button");
      btn.type = "button";
      btn.className = "dir-item-btn";

      const nameSpan = document.createElement("span");
      nameSpan.className = "mono";
      nameSpan.textContent = entry.name;

      const arrow = document.createElement("span");
      arrow.textContent = "进入 →";
      arrow.className = "dialog-hint";

      btn.appendChild(nameSpan);
      btn.appendChild(arrow);
      btn.addEventListener("click", () => loadDirectory(entry.path, false));

      li.appendChild(btn);
      el.dirList.appendChild(li);
    }
  }

  function renderScanScheduleWarnings(count, warnings) {
    el.scheduleWarningBanner.replaceChildren();
    if (!count || count <= 0) {
      el.scheduleWarningBanner.hidden = true;
      return;
    }
    el.scheduleWarningBanner.hidden = false;

    const head = document.createElement("div");
    head.className = "warning-banner-head";
    const msg = document.createElement("span");
    msg.textContent = `排班时间范围提醒：本次扫描有 ${count} 条数据的文件夹时间未落入排班工作时间段，已按目录后缀回退或归属「未分配」。`;
    head.appendChild(msg);
    el.scheduleWarningBanner.appendChild(head);

    if (Array.isArray(warnings) && warnings.length > 0) {
      const det = document.createElement("details");
      const sum = document.createElement("summary");
      sum.textContent = `查看未覆盖明细（显示前 ${warnings.length} 条）`;
      const ul = document.createElement("ul");
      ul.className = "warning-banner-list mono";
      for (const w of warnings) {
        const li = document.createElement("li");
        li.textContent = `${w.episodeId} -> ${w.warning}`;
        ul.appendChild(li);
      }
      det.append(sum, ul);
      el.scheduleWarningBanner.appendChild(det);
    }
  }

  async function refreshSavedEpisodeCount() {
    try {
      const resp = await fetch("/api/config");
      if (!resp.ok) return;
      const cfg = await resp.json();
      if (typeof cfg.totalSavedEpisodes === "number") {
        el.savedCountBadge.textContent = String(cfg.totalSavedEpisodes);
      }
    } catch (_) {
      // 忽略刷新徽标时的瞬时网络错误
    }
  }

  // 首次进入人员统计页签时才下载并初始化统计模块。
  async function ensureStatsController() {
    if (!statsControllerPromise) {
      statsControllerPromise = import("./js/stats.js")
        .then(({ createStatsController }) => {
          statsController = createStatsController({
            state,
            el,
            loadDirectory,
            formatHMS,
            formatBytes,
            createTableCell,
            createPlainHeaderCell,
            OP_SOURCE_LABELS,
            QC_LABELS,
            refreshSavedEpisodeCount
          });
          statsController.bindEvents();
          return statsController;
        })
        .catch((err) => {
          statsControllerPromise = null;
          throw err;
        });
    }
    return statsControllerPromise;
  }

  function bindTabEvents() {
    el.tabScanBtn.addEventListener("click", () => switchTab("scan"));
    el.tabStatsBtn.addEventListener("click", () => switchTab("stats"));
    for (const tabBtn of [el.tabScanBtn, el.tabStatsBtn]) {
      tabBtn.addEventListener("keydown", (evt) => {
        if (evt.key === "ArrowRight" || evt.key === "ArrowLeft") {
          evt.preventDefault();
          const next = tabBtn === el.tabScanBtn ? el.tabStatsBtn : el.tabScanBtn;
          next.focus();
        }
      });
    }
  }

  async function switchTab(tab) {
    state.activeTab = tab;
    const isScan = tab === "scan";
    el.tabScanBtn.setAttribute("aria-selected", String(isScan));
    el.tabStatsBtn.setAttribute("aria-selected", String(!isScan));
    el.scanPanel.hidden = !isScan;
    el.statsPanel.hidden = isScan;
    if (!isScan) {
      try {
        const stats = await ensureStatsController();
        await stats.loadDashboard();
      } catch (err) {
        el.statsErrorBanner.textContent = err.message || "加载统计模块失败";
        el.statsErrorBanner.hidden = false;
      }
    }
  }

  // 将连续输入合并到下一帧，避免每次按键都完整重建明细表。
  function scheduleResultsRender() {
    if (detailRenderPending) return;
    detailRenderPending = true;
    requestAnimationFrame(() => {
      detailRenderPending = false;
      renderResults();
    });
  }

  init();
})();
