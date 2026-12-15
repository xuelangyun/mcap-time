import { formatHMS, formatBytes } from "./js/core/format.js";
import { createScanResultsController } from "./js/scan.js";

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

  const scanResults = createScanResultsController({
    state,
    el,
    STATUS_LABELS,
    LEVEL_LABELS,
    QC_LABELS,
    OP_SOURCE_LABELS,
    formatHMS,
    formatBytes,
    isPlayableTopic,
    shortTopicName,
    playItemTopic,
    openItemFolder,
    requestDeleteItem
  });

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
      scanResults.renderResults();
    });

    el.clearGroupBtn.addEventListener("click", () => {
      state.selectedGroupName = null;
      state.selectedGroupOperatorCode = null;
      scanResults.renderResults();
    });

    for (const input of [el.minDurationInput, el.maxDurationInput]) {
      input.addEventListener("input", () => {
        state.durationMinSeconds = el.minDurationInput.value;
        state.durationMaxSeconds = el.maxDurationInput.value;
        scheduleResultsRender();
      });
    }

    el.clearDurationFilterBtn.addEventListener("click", () => {
      scanResults.resetDetailFilters();
      scanResults.renderResults();
    });

    for (const btn of [el.filterAllBtn, el.filterOkBtn, el.filterErrBtn]) {
      btn.addEventListener("click", () => {
        state.filterMode = btn.dataset.filter;
        state.detailStatusFilter = state.filterMode === "ok" ? "ok" : "";
        el.detailStatusFilter.value = state.detailStatusFilter;
        scanResults.syncDetailFilterChips();
        scanResults.renderResults();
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
      scanResults.syncDetailFilterChips();
      scanResults.renderResults();
    });

    el.detailQcFilter.addEventListener("change", () => {
      state.detailQcFilter = el.detailQcFilter.value;
      scanResults.renderResults();
    });

    el.detailUploadFilter.addEventListener("change", () => {
      state.detailUploadFilter = el.detailUploadFilter.value;
      scanResults.renderResults();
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
      scanResults.resetDetailFilters();

      scanResults.renderResults();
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
      scanResults.renderResults();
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
      scanResults.renderResults();
    });
  }

  init();
})();
