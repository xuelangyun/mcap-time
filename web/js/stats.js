import { createTableCell, createPlainHeaderCell } from "./core/dom.js";

/**
 * 人员时长统计模块。
 * 首次打开统计页签时由 app.js 动态加载，避免扫描页初始化时解析统计界面逻辑。
 */
export function createStatsController({
  state,
  el,
  loadDirectory,
  formatHMS,
  formatBytes,
  OP_SOURCE_LABELS,
  QC_LABELS,
  refreshSavedEpisodeCount
}) {
  let summaryRequestController = null;
  let episodesRequestController = null;
  let episodeDetailRequestController = null;
  let cloudPollTimer = null;
  let statusRequestController = null;

  function apiBase() {
    return state.statsScope === "cloud" ? "/api/cloud-stats" : "/api/stats";
  }

  function applyScopeUI() {
    const isCloud = state.statsScope === "cloud";
    if (el.statsSubTabLocalBtn) {
      el.statsSubTabLocalBtn.setAttribute("aria-selected", String(!isCloud));
    }
    if (el.statsSubTabCloudBtn) {
      el.statsSubTabCloudBtn.setAttribute("aria-selected", String(isCloud));
    }
    if (el.statsIngestBtn) el.statsIngestBtn.hidden = isCloud;
    if (el.openScheduleBtn) el.openScheduleBtn.hidden = isCloud;
    if (el.dbPathNote) el.dbPathNote.hidden = isCloud;
    if (el.statsCloudLiveStrip) el.statsCloudLiveStrip.hidden = !isCloud;
    if (el.statsClientField) el.statsClientField.hidden = !isCloud;
    if (el.statsPgSyncField) el.statsPgSyncField.hidden = isCloud;
    if (el.statsUploadedOfflineOpt) {
      el.statsUploadedOfflineOpt.hidden = !isCloud;
      el.statsUploadedOfflineOpt.disabled = !isCloud;
    }
    if (isCloud) {
      el.statsScheduleWarnBanner.hidden = true;
    } else if (state.statsFilter.uploaded === "offline") {
      state.statsFilter.uploaded = "";
      if (el.statsUploadedSelect) el.statsUploadedSelect.value = "";
    }
    updateMoreFilterBadge();
  }

  function setScope(nextScope) {
    const target = nextScope === "cloud" ? "cloud" : "local";
    if (state.statsScope === target) return;
    state.statsScope = target;
    state.statsPage = 1;
    applyScopeUI();
    if (target === "cloud") {
      startCloudPolling();
    } else {
      stopCloudPolling();
    }
    loadStatsDashboard();
  }

  function startCloudPolling() {
    stopCloudPolling();
    if (state.activeTab !== "stats" || state.statsScope !== "cloud") return;
    cloudPollTimer = window.setInterval(() => {
      if (state.activeTab !== "stats" || state.statsScope !== "cloud") {
        stopCloudPolling();
        return;
      }
      if (document.visibilityState !== "visible" || el.episodeDetailDialog?.open) {
        return;
      }
      void loadStatsDashboard({ silent: true });
    }, 5000);
  }

  function stopCloudPolling() {
    if (cloudPollTimer !== null) {
      window.clearInterval(cloudPollTimer);
      cloudPollTimer = null;
    }
  }

  function bindStatsEvents() {
    const subTabs = [el.statsSubTabLocalBtn, el.statsSubTabCloudBtn].filter(Boolean);
    el.statsSubTabLocalBtn?.addEventListener("click", () => setScope("local"));
    el.statsSubTabCloudBtn?.addEventListener("click", () => setScope("cloud"));
    subTabs.forEach((btn, idx) => {
      btn.addEventListener("keydown", (evt) => {
        if (evt.key === "ArrowLeft" || evt.key === "ArrowRight") {
          evt.preventDefault();
          const delta = evt.key === "ArrowRight" ? 1 : -1;
          const next = subTabs[(idx + delta + subTabs.length) % subTabs.length];
          next.focus();
          next.click();
        }
      });
    });

    el.statsSyncNowBtn?.addEventListener("click", triggerManualCloudSync);
    el.cloudLiveFailedBtn?.addEventListener("click", () => {
      state.statsFilter.uploaded = state.statsFilter.uploaded === "failed" ? "" : "failed";
      syncInputsFromFilter();
      if (el.statsMoreFilters && state.statsFilter.uploaded) {
        el.statsMoreFilters.open = true;
      }
      state.statsPage = 1;
      loadStatsDashboard();
    });

    document.addEventListener("visibilitychange", () => {
      if (document.visibilityState === "visible" && state.activeTab === "stats" && state.statsScope === "cloud") {
        void loadStatsDashboard({ silent: true });
        startCloudPolling();
      } else if (document.visibilityState !== "visible") {
        stopCloudPolling();
      }
    });

    el.statsIngestBtn.addEventListener("click", async () => {
      state.dirBrowsePurpose = "stats_ingest";
      el.dirConfirmBtn.textContent = "扫描此目录并入库";
      el.dirDialog.showModal();
      await loadDirectory("", true, {
        autoSelectDetected: true,
        existingPaths: [],
        multiSelect: false,
        confirmLabel: "扫描此目录并入库"
      });
    });

    el.refreshStatsBtn.addEventListener("click", () => loadStatsDashboard());
    el.openScheduleBtn.addEventListener("click", openScheduleModal);

    el.statsFilterForm.addEventListener("submit", (evt) => {
      evt.preventDefault();
      syncFilterFromInputs();
      state.statsPage = 1;
      loadStatsDashboard();
    });

    el.statsResetFilterBtn.addEventListener("click", () => {
      state.statsFilter = {
        dateFrom: "",
        dateTo: "",
        operatorCode: "",
        taskCode: "",
        qcStatus: "",
        scanStatus: "",
        uploaded: "",
        pgSync: "",
        client: "",
        keyword: "",
        onlyUncovered: false
      };
      syncInputsFromFilter();
      state.statsPage = 1;
      loadStatsDashboard();
    });

    el.clearOperatorDrillBtn.addEventListener("click", () => {
      state.statsFilter.operatorCode = "";
      el.statsOperatorSelect.value = "";
      state.statsPage = 1;
      loadStatsDashboard();
    });

    el.statsSortSelect.addEventListener("change", () => {
      const [col, dir] = String(el.statsSortSelect.value || "operate_time:desc").split(":");
      state.statsSortBy = col || "operate_time";
      state.statsSortOrder = dir || "desc";
      state.statsPage = 1;
      loadEpisodesList();
    });

    el.epPrevPageBtn.addEventListener("click", () => {
      if (state.statsPage > 1) {
        state.statsPage -= 1;
        loadEpisodesList();
      }
    });

    el.epNextPageBtn.addEventListener("click", () => {
      const maxPage = Math.max(1, Math.ceil(state.statsTotalEpisodes / state.statsPageSize));
      if (state.statsPage < maxPage) {
        state.statsPage += 1;
        loadEpisodesList();
      }
    });



    el.exportExcelBtn.addEventListener("click", () => {
      syncFilterFromInputs();
      window.location.href = `${apiBase()}/export/report.xlsx?${buildFilterQuery()}`;
    });

    el.importScheduleFileBtn.addEventListener("click", () => importSchedule({ filePath: el.scheduleFilePathInput.value.trim() }));
    el.importScheduleTextBtn.addEventListener("click", () => importSchedule({ content: el.scheduleTextInput.value }));
    el.addScheduleRowBtn.addEventListener("click", () => {
      state.scheduleRows.push({ workDate: "", operatorCode: "", startText: "08:00", endText: "12:00", note: "" });
      renderScheduleRows();
    });
    el.saveScheduleBtn.addEventListener("click", saveScheduleRows);
    el.episodeDetailDialog.addEventListener("close", () => {
      episodeDetailRequestController?.abort();
      episodeDetailRequestController = null;
    });
  }

  async function runDirectIngest(targetPath) {
    showStatsError("");
    showStatsNotice(`正在扫描并入库：${targetPath} ...`);
    el.statsIngestBtn.disabled = true;
    try {
      const resp = await fetch("/api/scan", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ path: targetPath, saveToDb: true, autoIncludeFail: true })
      });
      const data = await resp.json();
      if (!resp.ok) {
        throw new Error(data.error || `扫描入库失败 (${resp.status})`);
      }
      if (data.ingestSummary) {
        const s = data.ingestSummary;
        showStatsNotice(`入库完成：共 ${s.totalScanned} 条（新增 ${s.insertedCount} / 更新 ${s.updatedCount} / 缓存命中 ${s.cacheHitCount}）· ${data.scheduleInfo || ""}`);
      } else {
        showStatsNotice("扫描入库完成。");
      }
      await refreshSavedEpisodeCount();
      await loadStatsDashboard();
    } catch (err) {
      showStatsError(err.message || "扫描入库失败");
    } finally {
      el.statsIngestBtn.disabled = false;
    }
  }

  function showStatsError(msg) {
    el.statsErrorBanner.textContent = msg;
    el.statsErrorBanner.hidden = !msg;
  }

  function showStatsNotice(msg) {
    el.statsNoticeBanner.textContent = msg;
    el.statsNoticeBanner.hidden = !msg;
  }

  function syncFilterFromInputs() {
    state.statsFilter.dateFrom = el.statsDateFrom.value;
    state.statsFilter.dateTo = el.statsDateTo.value;
    state.statsFilter.operatorCode = el.statsOperatorSelect.value;
    state.statsFilter.taskCode = el.statsTaskSelect.value;
    state.statsFilter.qcStatus = el.statsQcSelect.value;
    state.statsFilter.scanStatus = el.statsScanStatusSelect.value;
    state.statsFilter.uploaded = el.statsUploadedSelect.value;
    if (el.statsPgSyncSelect) {
      state.statsFilter.pgSync = el.statsPgSyncSelect.value;
    }
    if (el.statsClientSelect) {
      state.statsFilter.client = el.statsClientSelect.value;
    }
    state.statsFilter.keyword = el.statsKeywordInput.value.trim();
    updateMoreFilterBadge();
  }

  function syncInputsFromFilter() {
    el.statsDateFrom.value = state.statsFilter.dateFrom;
    el.statsDateTo.value = state.statsFilter.dateTo;
    el.statsOperatorSelect.value = state.statsFilter.operatorCode;
    el.statsTaskSelect.value = state.statsFilter.taskCode;
    el.statsQcSelect.value = state.statsFilter.qcStatus;
    el.statsScanStatusSelect.value = state.statsFilter.scanStatus;
    el.statsUploadedSelect.value = state.statsFilter.uploaded;
    if (el.statsPgSyncSelect) {
      el.statsPgSyncSelect.value = state.statsFilter.pgSync;
    }
    if (el.statsClientSelect) {
      el.statsClientSelect.value = state.statsFilter.client;
    }
    el.statsKeywordInput.value = state.statsFilter.keyword;
    updateMoreFilterBadge();
  }

  function updateMoreFilterBadge() {
    if (!el.statsMoreFilterBadge) return;
    const f = state.statsFilter;
    const vals = [f.taskCode, f.qcStatus, f.scanStatus, f.uploaded];
    if (state.statsScope === "cloud") {
      vals.push(f.client);
    } else {
      vals.push(f.pgSync);
    }
    const count = vals.filter(Boolean).length;
    el.statsMoreFilterBadge.textContent = String(count);
    el.statsMoreFilterBadge.hidden = count === 0;
  }

  function buildFilterQuery() {
    const params = new URLSearchParams();
    const f = state.statsFilter;
    if (f.dateFrom) params.set("dateFrom", f.dateFrom);
    if (f.dateTo) params.set("dateTo", f.dateTo);
    if (f.operatorCode) params.set("operatorCode", f.operatorCode);
    if (f.taskCode) params.set("taskCode", f.taskCode);
    if (f.qcStatus) params.set("qcStatus", f.qcStatus);
    if (f.scanStatus) params.set("scanStatus", f.scanStatus);
    if (f.uploaded) params.set("uploaded", f.uploaded);
    if (state.statsScope !== "cloud" && f.pgSync) params.set("pgSync", f.pgSync);
    if (state.statsScope === "cloud" && f.client) params.set("client", f.client);
    if (f.keyword) params.set("keyword", f.keyword);
    if (state.statsScope !== "cloud" && f.onlyUncovered) params.set("onlyUncovered", "1");
    return params.toString();
  }

  function renderStatsScheduleBanner(uncoveredCount) {
    el.statsScheduleWarnBanner.replaceChildren();
    if (!uncoveredCount && !state.statsFilter.onlyUncovered) {
      el.statsScheduleWarnBanner.hidden = true;
      return;
    }
    el.statsScheduleWarnBanner.hidden = false;

    const head = document.createElement("div");
    head.className = "warning-banner-head";
    const msg = document.createElement("span");
    msg.textContent = uncoveredCount > 0
      ? `排班范围提示：当前筛选范围内共有 ${uncoveredCount} 条数据的操作时间未落入排班时间段（已在明细及导出 Excel 的「排班提醒」列标注）。`
      : "当前仅查看未落入排班时间段的记录。";
    const toggleBtn = document.createElement("button");
    toggleBtn.type = "button";
    toggleBtn.className = "btn btn-secondary btn-sm";
    toggleBtn.textContent = state.statsFilter.onlyUncovered ? "显示全部记录" : "仅看超排班记录";
    toggleBtn.addEventListener("click", () => {
      state.statsFilter.onlyUncovered = !state.statsFilter.onlyUncovered;
      state.statsPage = 1;
      loadStatsDashboard();
    });
    head.append(msg, toggleBtn);
    el.statsScheduleWarnBanner.appendChild(head);
  }

  function renderCloudStatusBadge(status) {
    if (!el.statsCloudSyncBadge || !status) return;
    el.statsCloudSyncBadge.hidden = false;
    const pending = Number(status.pendingSyncCount || 0);
    if (status.online) {
      el.statsCloudSyncBadge.className = "badge badge-ok tabular";
      el.statsCloudSyncBadge.textContent = pending > 0
        ? `云端在线 · 待同步 ${pending} 条`
        : "云端在线 · 已同步";
      el.statsCloudSyncBadge.title = `${status.databaseLabel || ""}\n本机: ${status.hostname || "-"} (${status.localIp || "-"})\n最近同步: ${status.lastSyncedAt || "-"}`;
    } else {
      el.statsCloudSyncBadge.className = "badge badge-warn tabular";
      el.statsCloudSyncBadge.textContent = pending > 0
        ? `云端离线 · 待同步 ${pending} 条`
        : "云端离线";
      el.statsCloudSyncBadge.title = status.lastError || "云端数据库暂不可用，不影响本地记录";
    }
  }

  async function loadCloudStatus() {
    if (!el.statsCloudSyncBadge) return;
    statusRequestController?.abort();
    const controller = new AbortController();
    statusRequestController = controller;
    try {
      const resp = await fetch("/api/cloud-stats/status", {
        cache: "no-store",
        signal: controller.signal
      });
      if (!resp.ok) return;
      const data = await resp.json();
      state.cloudStatus = data;
      renderCloudStatusBadge(data);
    } catch (_) {
      // 忽略网络取消
    } finally {
      if (statusRequestController === controller) {
        statusRequestController = null;
      }
    }
  }

  async function triggerManualCloudSync() {
    if (!el.statsSyncNowBtn) return;
    el.statsSyncNowBtn.disabled = true;
    try {
      const resp = await fetch("/api/cloud-stats/sync", { method: "POST" });
      const data = await resp.json();
      state.cloudStatus = data;
      renderCloudStatusBadge(data);
      if (data.online) {
        showStatsNotice(`云端同步完成（待同步积压 ${data.pendingSyncCount || 0} 条）。`);
        await loadStatsDashboard({ silent: true });
      } else {
        showStatsError(data.lastError || "云端数据库暂不可用，数据已保存在本机");
      }
    } catch (err) {
      showStatsError(err.message || "触发同步失败");
    } finally {
      el.statsSyncNowBtn.disabled = false;
    }
  }

  function formatSpeedMBs(bps) {
    const val = Number(bps || 0);
    if (!Number.isFinite(val) || val <= 0) return "0.00 MB/s";
    return `${(val / (1024 * 1024)).toFixed(2)} MB/s`;
  }

  async function loadStatsDashboard(options = {}) {
    const silent = Boolean(options && options.silent);
    state.statsLoadedOnce = true;
    applyScopeUI();
    if (!silent) {
      showStatsError("");
    }
    await Promise.all([loadCloudStatus(), loadStatsSummary({ silent }), loadEpisodesList({ silent })]);
  }

  async function loadStatsSummary(options = {}) {
    const silent = Boolean(options && options.silent);
    summaryRequestController?.abort();
    const controller = new AbortController();
    summaryRequestController = controller;
    try {
      const resp = await fetch(`${apiBase()}/summary?${buildFilterQuery()}`, {
        signal: controller.signal
      });
      const data = await resp.json();
      if (!resp.ok) {
        throw new Error(data.error || `查询汇总失败 (${resp.status})`);
      }

      const kpi = data.kpi || {};
      el.kpiTotalDuration.textContent = formatHMS(kpi.totalDurationNs || 0);
      el.kpiTotalSub.textContent = `${kpi.totalCount || 0} 条 · ${((kpi.totalDurationNs || 0) / 1e9).toFixed(1)} 秒`;
      el.kpiPassDuration.textContent = formatHMS(kpi.passDurationNs || 0);
      el.kpiPassSub.textContent = `${kpi.passCount || 0} 条 · 已质检合格率 ${Number(kpi.inspectedPassRate || 0).toFixed(1)}%`;
      el.kpiFailDuration.textContent = formatHMS(kpi.failDurationNs || 0);
      el.kpiFailSub.textContent = `${kpi.failCount || 0} 条`;
      el.kpiPendingDuration.textContent = formatHMS(kpi.pendingDurationNs || 0);
      el.kpiPendingSub.textContent = `${kpi.pendingCount || 0} 条`;
      el.kpiUploadedDuration.textContent = formatHMS(kpi.uploadedDurationNs || 0);
      el.kpiUploadedSub.textContent = `${kpi.uploadedCount || 0} 条`;

      if (state.statsScope === "cloud" && el.statsCloudLiveStrip) {
        el.cloudLiveUploadingCount.textContent = String(kpi.uploadingCount || 0);
        el.cloudLiveSpeed.textContent = formatSpeedMBs(kpi.globalSpeedBps || 0);
        el.cloudLiveQueuedCount.textContent = String(kpi.queuedCount || 0);
        el.cloudLiveOfflineCount.textContent = String(kpi.offlineCount || 0);
        el.cloudLiveFailedCount.textContent = String(kpi.failedCount || 0);
        el.cloudLiveFailedBtn.classList.toggle("is-active", state.statsFilter.uploaded === "failed");
        el.cloudLiveOnlineClients.textContent = String(kpi.onlineClientCount || 0);
      }

      populateFilterSelects(data.options || {});
      renderOperatorsTable(data.operators || []);
      if (state.statsScope === "cloud") {
        el.statsScheduleWarnBanner.hidden = true;
      } else {
        renderStatsScheduleBanner(kpi.scheduleUncoveredCount || 0);
      }
      el.clearOperatorDrillBtn.hidden = !state.statsFilter.operatorCode;
    } catch (err) {
      if (err.name === "AbortError") return;
      if (!silent) {
        showStatsError(err.message || "加载汇总数据失败");
      }
    } finally {
      if (summaryRequestController === controller) {
        summaryRequestController = null;
      }
    }
  }

  function populateFilterSelects(options) {
    const refill = (selectEl, defaultLabel, items, getValue, getLabel, currentVal) => {
      if (!selectEl) return;
      selectEl.replaceChildren();
      const first = document.createElement("option");
      first.value = "";
      first.textContent = defaultLabel;
      selectEl.appendChild(first);
      for (const item of items) {
        const opt = document.createElement("option");
        opt.value = getValue(item);
        opt.textContent = getLabel(item);
        opt.selected = opt.value === currentVal;
        selectEl.appendChild(opt);
      }
    };

    refill(el.statsOperatorSelect, "全部人员", options.operators || [], (x) => x, (x) => x, state.statsFilter.operatorCode);
    refill(el.statsTaskSelect, "全部任务", options.tasks || [], (x) => x, (x) => x, state.statsFilter.taskCode);
    if (state.statsScope === "cloud") {
      refill(
        el.statsClientSelect,
        "全部客户端",
        options.clients || [],
        (x) => (x && x.value) || "",
        (x) => (x && x.label) || "",
        state.statsFilter.client
      );
    }
  }

  function renderOperatorsTable(rows) {
    const prevWrap = el.operatorsSummaryContainer.querySelector(".result-table-wrapper");
    const prevScrollTop = prevWrap ? prevWrap.scrollTop : 0;
    const prevScrollLeft = prevWrap ? prevWrap.scrollLeft : 0;

    el.operatorsSummaryContainer.replaceChildren();
    if (!rows.length) {
      const note = document.createElement("p");
      note.className = "results-empty-note";
      note.textContent = state.statsScope === "cloud"
        ? "云端数据库暂无符合条件的数据记录。"
        : "暂无已入库统计数据，请先点击「扫描磁盘入库」或在「目录扫描」中开启「同步入库」。";
      el.operatorsSummaryContainer.appendChild(note);
      return;
    }

    const wrapper = document.createElement("div");
    wrapper.className = "table-wrapper result-table-wrapper";
    wrapper.tabIndex = 0;
    wrapper.setAttribute("role", "region");
    wrapper.setAttribute("aria-label", "按人员时长汇总表");

    const table = document.createElement("table");
    table.className = "result-table operators-table";

    // 按 11 列内容预设比例，避免自动布局压缩时长与统计列。
    const columnWidths = ["9%", "9%", "7%", "9%", "7%", "9%", "7%", "9%", "8%", "14%", "12%"];
    const colgroup = document.createElement("colgroup");
    for (const width of columnWidths) {
      const col = document.createElement("col");
      col.style.width = width;
      colgroup.appendChild(col);
    }
    table.appendChild(colgroup);

    const thead = document.createElement("thead");
    const hr = document.createElement("tr");
    hr.append(
      createPlainHeaderCell("采集人员"),
      createPlainHeaderCell("总时长", "num-col"),
      createPlainHeaderCell("总条数", "num-col"),
      createPlainHeaderCell("合格时长", "num-col"),
      createPlainHeaderCell("合格条数", "num-col"),
      createPlainHeaderCell("不合格时长", "num-col"),
      createPlainHeaderCell("不合格条数", "num-col"),
      createPlainHeaderCell("待质检时长", "num-col"),
      createPlainHeaderCell("已质检合格率", "num-col"),
      createPlainHeaderCell("已上传(条/时长)", "num-col"),
      createPlainHeaderCell("天数 / 任务数", "num-col")
    );
    thead.appendChild(hr);
    table.appendChild(thead);

    const tbody = document.createElement("tbody");
    for (const r of rows) {
      const tr = document.createElement("tr");
      tr.className = "operator-row";
      if (state.statsFilter.operatorCode === r.operatorCode) {
        tr.classList.add("is-selected");
      }
      tr.addEventListener("click", () => {
        state.statsFilter.operatorCode = state.statsFilter.operatorCode === r.operatorCode ? "" : r.operatorCode;
        el.statsOperatorSelect.value = state.statsFilter.operatorCode;
        state.statsPage = 1;
        loadStatsDashboard();
      });

      const opCell = createTableCell(tr, "采集人员", "mono");
      opCell.textContent = r.operatorCode || "未分配";
      opCell.title = opCell.textContent;
      createTableCell(tr, "总时长", "tabular mono num-col").textContent = formatHMS(r.totalDurationNs || 0);
      createTableCell(tr, "总条数", "tabular num-col").textContent = String(r.totalCount || 0);
      createTableCell(tr, "合格时长", "tabular mono num-col").textContent = formatHMS(r.passDurationNs || 0);
      createTableCell(tr, "合格条数", "tabular num-col").textContent = String(r.passCount || 0);
      createTableCell(tr, "不合格时长", "tabular mono num-col").textContent = formatHMS(r.failDurationNs || 0);
      createTableCell(tr, "不合格条数", "tabular num-col").textContent = String(r.failCount || 0);
      createTableCell(tr, "待质检时长", "tabular mono num-col").textContent = formatHMS(r.pendingDurationNs || 0);
      createTableCell(tr, "已质检合格率", "tabular num-col").textContent = `${Number(r.inspectedPassRate || 0).toFixed(1)}%`;
      createTableCell(tr, "已上传", "tabular num-col").textContent = `${r.uploadedCount || 0} / ${formatHMS(r.uploadedDurationNs || 0)}`;
      createTableCell(tr, "天数/任务", "tabular num-col").textContent = `${r.workDays || 0} 天 / ${r.taskCount || 0} 任务`;
      tbody.appendChild(tr);
    }
    table.appendChild(tbody);
    wrapper.appendChild(table);
    el.operatorsSummaryContainer.appendChild(wrapper);
    wrapper.scrollTop = prevScrollTop;
    wrapper.scrollLeft = prevScrollLeft;
  }

  async function loadEpisodesList(options = {}) {
    const silent = Boolean(options && options.silent);
    episodesRequestController?.abort();
    const controller = new AbortController();
    episodesRequestController = controller;
    try {
      const qs = buildFilterQuery();
      const url = `${apiBase()}/episodes?${qs}&sortBy=${encodeURIComponent(state.statsSortBy)}&sortOrder=${encodeURIComponent(state.statsSortOrder)}&page=${state.statsPage}&pageSize=${state.statsPageSize}`;
      const resp = await fetch(url, { signal: controller.signal });
      const data = await resp.json();
      if (!resp.ok) {
        throw new Error(data.error || `查询明细失败 (${resp.status})`);
      }

      state.statsTotalEpisodes = Number(data.total || 0);
      const opLabel = state.statsFilter.operatorCode ? `（人员: ${state.statsFilter.operatorCode}）` : "";
      const scopeLabel = state.statsScope === "cloud" ? "云端数据明细" : "单条数据明细";
      el.statsEpisodesHeading.textContent = `${scopeLabel}${opLabel} · 共 ${state.statsTotalEpisodes} 条`;
      renderEpisodesTable(data.items || []);

      const totalPages = Math.max(1, Math.ceil(state.statsTotalEpisodes / state.statsPageSize));
      el.episodesPagination.hidden = state.statsTotalEpisodes === 0;
      el.episodesPageInfo.textContent = `第 ${state.statsPage} / ${totalPages} 页（每页 ${state.statsPageSize} 条）`;
      el.epPrevPageBtn.disabled = state.statsPage <= 1;
      el.epNextPageBtn.disabled = state.statsPage >= totalPages;
    } catch (err) {
      if (err.name === "AbortError") return;
      if (!silent) {
        showStatsError(err.message || "加载单条明细失败");
      }
    } finally {
      if (episodesRequestController === controller) {
        episodesRequestController = null;
      }
    }
  }

  function formatOperateTimeSeconds(value) {
    if (!value) return "-";
    return String(value).replace(/(\d{2}:\d{2}:\d{2})\.\d+/, "$1");
  }

  function formatUploadCompletedTime(value) {
    if (!value) return "-";
    const raw = String(value).trim();
    if (!raw) return "-";
    // 兼容 ISO8601 UTC 时间戳，按本地时区统一格式化为 YYYY-MM-DD HH:MM:SS
    if (/[T ]/.test(raw) && /(?:Z|[+-]\d{2}:?\d{2})$/i.test(raw)) {
      const dt = new Date(raw);
      if (!Number.isNaN(dt.getTime())) {
        const pad = (n) => String(n).padStart(2, "0");
        return `${dt.getFullYear()}-${pad(dt.getMonth() + 1)}-${pad(dt.getDate())} ${pad(dt.getHours())}:${pad(dt.getMinutes())}:${pad(dt.getSeconds())}`;
      }
    }
    return formatOperateTimeSeconds(raw);
  }

  function buildLiveStatusBadge(item) {
    const live = String(item.liveStatus || "").toLowerCase();
    const pct = Math.max(0, Math.min(100, Math.round(Number(item.uploadProgress || 0) * 100)));
    const hasErr = Boolean(item.failureReason) || live === "error";

    if (item.uploaded || live === "completed") {
      const span = document.createElement("span");
      span.className = "upload-tag is-live-done";
      span.textContent = "已上传";
      return span;
    }
    if (live === "uploading") {
      const span = document.createElement("span");
      span.className = "live-pill is-live-uploading tabular";
      span.textContent = `正在上传 ${pct}% · ${formatSpeedMBs(item.uploadSpeedBps)}`;
      span.title = item.currentUploadFile ? `正在传输: ${item.currentUploadFile}` : span.textContent;
      return span;
    }
    if (live === "preparing") {
      const span = document.createElement("span");
      span.className = "live-pill is-live-uploading";
      span.textContent = "准备中";
      return span;
    }
    if (live === "verifying") {
      const span = document.createElement("span");
      span.className = "live-pill is-live-uploading";
      span.textContent = "校验确认中";
      return span;
    }
    if (live === "queued") {
      const span = document.createElement("span");
      span.className = "live-pill is-live-queued";
      span.textContent = "排队中";
      return span;
    }
    if (live === "paused") {
      const span = document.createElement("span");
      span.className = "live-pill is-live-queued";
      span.textContent = "已暂停";
      return span;
    }
    if (live === "offline") {
      const span = document.createElement("span");
      span.className = "live-pill is-live-offline";
      span.textContent = "连接中断";
      span.title = "超过 30 秒未收到该节点上传心跳，已将展示速度归零";
      return span;
    }
    if (hasErr) {
      const span = document.createElement("span");
      span.className = "live-pill is-live-error";
      span.textContent = "失败";
      span.title = item.failureReason || "处理失败";
      return span;
    }
    return null;
  }

  function formatSourceClientText(item) {
    const host = String(item.sourceHostname || "").trim();
    const ip = String(item.sourceLocalIp || "").trim();
    const user = String(item.sourceUploadUsername || "").trim();
    if (!host && !ip && !user) return "-";
    const base = host || item.sourceClientId || "-";
    const extras = [ip, user].filter(Boolean);
    return extras.length ? `${base} (${extras.join(" · ")})` : base;
  }

  function renderEpisodesTable(items) {
    const prevWrap = el.statsEpisodesContainer.querySelector(".episodes-table-wrapper");
    const prevScrollTop = prevWrap ? prevWrap.scrollTop : 0;
    const prevScrollLeft = prevWrap ? prevWrap.scrollLeft : 0;
    const isCloud = state.statsScope === "cloud";

    el.statsEpisodesContainer.replaceChildren();
    if (!items.length) {
      const note = document.createElement("p");
      note.className = "results-empty-note";
      note.textContent = "当前筛选条件下无匹配明细记录。";
      el.statsEpisodesContainer.appendChild(note);
      return;
    }

    const wrapper = document.createElement("div");
    wrapper.className = "table-wrapper result-table-wrapper episodes-table-wrapper";
    wrapper.tabIndex = 0;
    wrapper.setAttribute("role", "region");
    wrapper.setAttribute("aria-label", isCloud ? "云端单条数据明细表" : "单条数据明细表");

    const table = document.createElement("table");
    table.className = isCloud ? "result-table episodes-table is-cloud-mode" : "result-table episodes-table";

    const columnWidths = isCloud
      ? ["13%", "8%", "11%", "8%", "17%", "10%", "11%", "6%", "5%", "6%", "5%"]
      : ["13%", "8%", "11%", "9%", "20%", "10%", "10%", "7%", "6%", "6%"];
    const colgroup = document.createElement("colgroup");
    for (const width of columnWidths) {
      const col = document.createElement("col");
      col.style.width = width;
      colgroup.appendChild(col);
    }
    table.appendChild(colgroup);

    const thead = document.createElement("thead");
    const hr = document.createElement("tr");
    hr.append(
      createPlainHeaderCell("数据文件夹名", "ep-col-id"),
      createPlainHeaderCell("任务编号", "ep-col-task"),
      createPlainHeaderCell("操作时间", "ep-col-time"),
      createPlainHeaderCell("采集人员", "ep-col-op"),
      createPlainHeaderCell("质检与实时状态", "ep-col-qc"),
      createPlainHeaderCell("主视频时长", "ep-col-dur"),
      createPlainHeaderCell("上传时间", "ep-col-upload-time"),
      createPlainHeaderCell("质检员", "ep-col-inspector"),
      createPlainHeaderCell("文件大小", "ep-col-size")
    );
    if (isCloud) {
      hr.append(createPlainHeaderCell("来源电脑", "ep-col-client"));
    }
    hr.append(createPlainHeaderCell("操作", "ep-col-actions"));
    thead.appendChild(hr);
    table.appendChild(thead);

    const tbody = document.createElement("tbody");
    for (const item of items) {
      const tr = document.createElement("tr");

      const idCell = createTableCell(tr, "数据文件夹名", "mono ep-col-id");
      const idSpan = document.createElement("span");
      idSpan.className = "single-line result-item-name";
      idSpan.textContent = item.episodeId;
      idSpan.title = item.relativePath || item.episodeId;
      idCell.appendChild(idSpan);

      const taskCell = createTableCell(tr, "任务编号", "mono ep-col-task");
      const taskSpan = document.createElement("span");
      taskSpan.className = "single-line";
      taskSpan.textContent = item.taskCode || item.taskDir || "-";
      taskSpan.title = item.taskName ? `${item.taskDir} (${item.taskName})` : item.taskDir;
      taskCell.appendChild(taskSpan);

      const operateTimeCell = createTableCell(tr, "操作时间", "tabular mono operate-time-cell ep-col-time");
      operateTimeCell.textContent = formatOperateTimeSeconds(item.operateTime);

      const opCell = createTableCell(tr, "采集人员", "mono ep-col-op");
      const opGroup = document.createElement("div");
      opGroup.className = "badge-group";
      const opName = document.createElement("span");
      opName.textContent = item.operatorCode || "未分配";
      opGroup.appendChild(opName);
      if (!isCloud) {
        const srcTag = document.createElement("span");
        srcTag.className = "source-tag";
        srcTag.textContent = OP_SOURCE_LABELS[item.operatorSource] || item.operatorSource || "-";
        opGroup.appendChild(srcTag);
        if (item.scheduleWarning) {
          const warnTag = document.createElement("span");
          warnTag.className = "warn-tag";
          warnTag.textContent = "超排班";
          warnTag.title = item.scheduleWarning;
          opGroup.appendChild(warnTag);
        }
      }
      opCell.appendChild(opGroup);

      const qcCell = createTableCell(tr, "质检与实时状态", "ep-col-qc");
      const qcGroup = document.createElement("div");
      qcGroup.className = "badge-group";
      const qcBadge = document.createElement("span");
      qcBadge.className = `qc-badge qc-${item.qcStatus || "pending"}`;
      qcBadge.textContent = QC_LABELS[item.qcStatus] || item.qcStatus || "待质检";
      qcGroup.appendChild(qcBadge);
      const livePill = buildLiveStatusBadge(item);
      if (livePill) {
        qcGroup.appendChild(livePill);
      }
      if (!isCloud) {
        const pgTag = document.createElement("span");
        if (item.pgSynced) {
          pgTag.className = "pg-sync-tag is-pg-synced";
          pgTag.textContent = "云端已同步";
          pgTag.title = item.pgSyncedAt
            ? `已同步至云端数据库（${formatUploadCompletedTime(item.pgSyncedAt)}）`
            : "已同步至云端数据库";
        } else {
          pgTag.className = "pg-sync-tag is-pg-pending";
          pgTag.textContent = "待同步";
          pgTag.title = "本条记录或最新变更尚未同步至云端数据库";
        }
        qcGroup.appendChild(pgTag);
      }
      if (item.failureReason) {
        const errSpan = document.createElement("span");
        errSpan.className = "failure-reason-inline";
        errSpan.textContent = item.failureReason;
        errSpan.title = `[${item.failureStage || "error"}] ${item.failureReason}`;
        qcGroup.appendChild(errSpan);
      }
      qcCell.appendChild(qcGroup);

      createTableCell(tr, "主视频时长", "tabular mono ep-col-dur").textContent = item.primaryDurationNs > 0
        ? `${formatHMS(item.primaryDurationNs)} (${(item.primaryDurationNs / 1e9).toFixed(1)}s)`
        : "-";
      const uploadTimeCell = createTableCell(tr, "上传时间", "tabular mono ep-col-upload-time");
      uploadTimeCell.textContent = formatUploadCompletedTime(item.uploadCompletedAt);
      if (item.uploadCompletedAt) {
        uploadTimeCell.title = item.uploadCompletedAt;
      }

      const inspectorCell = createTableCell(tr, "质检员", "mono ep-col-inspector");
      const inspectorSpan = document.createElement("span");
      inspectorSpan.className = "single-line";
      inspectorSpan.textContent = item.inspectorUsername || "-";
      inspectorSpan.title = item.inspectorUsername || "";
      inspectorCell.appendChild(inspectorSpan);

      createTableCell(tr, "文件大小", "tabular ep-col-size").textContent = item.finFileSize > 0 ? formatBytes(item.finFileSize) : "-";

      if (isCloud) {
        const clientCell = createTableCell(tr, "来源电脑", "mono ep-col-client");
        const clientSpan = document.createElement("span");
        clientSpan.className = "single-line";
        const clientText = formatSourceClientText(item);
        clientSpan.textContent = clientText;
        clientSpan.title = clientText;
        clientCell.appendChild(clientSpan);
      }

      const actCell = createTableCell(tr, "操作", "ep-col-actions");
      const detailBtn = document.createElement("button");
      detailBtn.type = "button";
      detailBtn.className = "action-btn";
      detailBtn.textContent = "详情";
      detailBtn.addEventListener("click", () => openEpisodeDetail(item.episodeId));
      actCell.appendChild(detailBtn);

      tbody.appendChild(tr);
    }
    table.appendChild(tbody);
    wrapper.appendChild(table);
    el.statsEpisodesContainer.appendChild(wrapper);
    wrapper.scrollTop = prevScrollTop;
    wrapper.scrollLeft = prevScrollLeft;
  }

  async function openEpisodeDetail(episodeID) {
    episodeDetailRequestController?.abort();
    const controller = new AbortController();
    episodeDetailRequestController = controller;
    el.epDetailTitle.textContent = `数据详情 · ${episodeID}`;
    el.epDetailBody.replaceChildren();
    const loading = document.createElement("p");
    loading.textContent = "正在加载全量详情...";
    el.epDetailBody.appendChild(loading);
    el.episodeDetailDialog.showModal();

    try {
      const resp = await fetch(`${apiBase()}/episodes/${encodeURIComponent(episodeID)}`, {
        signal: controller.signal
      });
      const d = await resp.json();
      if (!resp.ok) {
        throw new Error(dataError(d, resp.status));
      }
      renderEpisodeDetailBody(d);
    } catch (err) {
      if (err.name === "AbortError" || episodeDetailRequestController !== controller) return;
      el.epDetailBody.replaceChildren();
      const errP = document.createElement("p");
      errP.className = "error-banner";
      errP.textContent = err.message || "加载详情失败";
      el.epDetailBody.appendChild(errP);
    } finally {
      if (episodeDetailRequestController === controller) {
        episodeDetailRequestController = null;
      }
    }
  }

  function dataError(data, status) {
    return (data && data.error) || `请求失败 (${status})`;
  }

  function renderEpisodeDetailBody(d) {
    el.epDetailBody.replaceChildren();

    const makeGroup = (title, pairs) => {
      const card = document.createElement("section");
      card.className = "detail-card-group";
      const h3 = document.createElement("h3");
      h3.textContent = title;
      card.appendChild(h3);

      const dl = document.createElement("dl");
      dl.className = "detail-kv-grid";
      for (const [k, v] of pairs) {
        const wrap = document.createElement("div");
        const dt = document.createElement("dt");
        dt.textContent = k;
        const dd = document.createElement("dd");
        dd.textContent = v === undefined || v === null || v === "" ? "-" : String(v);
        wrap.append(dt, dd);
        dl.appendChild(wrap);
      }
      card.appendChild(dl);
      return card;
    };

    el.epDetailBody.appendChild(makeGroup("云端实时状态与来源节点", [
      ["云端库同步", d.pgSynced
        ? (d.pgSyncedAt ? `云端已同步 (${formatUploadCompletedTime(d.pgSyncedAt)})` : "云端已同步")
        : "待同步"],
      ["实时状态", d.liveStatus || (d.uploaded ? "completed" : "idle")],
      ["传输进度 / 字节", `${Math.round(Number(d.uploadProgress || 0) * 100)}% (${formatBytes(d.transferredBytes || 0)} / ${formatBytes(d.uploadTotalBytes || 0)})`],
      ["实时上传速度", formatSpeedMBs(d.uploadSpeedBps)],
      ["当前传输文件", d.currentUploadFile],
      ["失败阶段", d.failureStage],
      ["完整失败原因", d.failureReason],
      ["来源客户端", formatSourceClientText(d)],
      ["状态最近更新", formatUploadCompletedTime(d.liveUpdatedAt)]
    ]));

    el.epDetailBody.appendChild(makeGroup("采集归属与存储位置", [
      ["数据唯一 ID", d.episodeId],
      ["采集人员", `${d.operatorCode || "未分配"} (${OP_SOURCE_LABELS[d.operatorSource] || d.operatorSource || "-"})`],
      ["命中排班规则", d.matchedScheduleRule],
      ["排班提醒", d.scheduleWarning],
      ["目录后缀人员", d.dirOperatorSuffix],
      ["操作时间", `${d.operateTime || "-"} (${d.operateTimeSource || "-"})`],
      ["任务目录 / 任务号", `${d.taskDir || "-"} / ${d.taskCode || "-"}`],
      ["来源桶", d.sourceBucket],
      ["相对路径（无盘符）", d.relativePath],
      ["首次 / 最近入库", `${d.firstSeenAt || "-"} / ${d.lastSeenAt || "-"}`]
    ]));

    el.epDetailBody.appendChild(makeGroup("质检状态与 qc_record.json", [
      ["质检状态", `${QC_LABELS[d.qcStatus] || d.qcStatus} (${d.qcStatusSource || "-"})`],
      ["标记文件", `.qc_pass=${d.hasPassMarker ? "有" : "无"} / .qc_fail=${d.hasFailMarker ? "有" : "无"}${d.markerWarning ? ` (${d.markerWarning})` : ""}`],
      ["质检员", `${d.inspectorUsername || "-"} (${d.inspectorSupplier || "-"})`],
      ["质检起止时间", `${d.inspectionStartedAt || "-"} ~ ${d.inspectionEndedAt || "-"}`],
      ["采集员账号", `${d.collectorUsername || "-"} (${d.collectorSupplier || "-"})`],
      ["qc_record 采集秒数", d.qcDurationSeconds ? `${Number(d.qcDurationSeconds).toFixed(3)}s (${d.qcTimingSource || "-"})` : "-"],
      ["主视频精确时长", d.primaryDurationNs > 0 ? `${formatHMS(d.primaryDurationNs)} (${(d.primaryDurationNs / 1e9).toFixed(3)}s, ${d.primaryFrameCount}帧)` : "-"],
      ["MCAP 全局时长", d.globalDurationNs > 0 ? `${(d.globalDurationNs / 1e9).toFixed(3)}s (消息数 ${d.totalMessages || 0})` : "-"]
    ]));

    el.epDetailBody.appendChild(makeGroup("上传回执与设备元数据 (meta.json)", [
      ["是否已上传", d.uploaded ? `是 (${d.uploadStatus})` : "否"],
      ["Upload ID", d.uploadId],
      ["OSS 前缀", d.uploadPrefix],
      ["上传完成时间", d.uploadCompletedAt],
      ["设备 SN / 机器人", `${d.deviceSn || "-"} / ${d.robotId || "-"} (${d.robotModel || "-"})`],
      ["任务名称 / 场景", `${d.taskName || "-"} / ${d.sceneName || "-"}`],
      ["环境 ID / 地区", `${d.environmentId || "-"} / ${d.city || ""} ${d.stateProvince || ""}`],
      ["任务说明", d.taskInstruction],
      ["目录辅助文件", `meta.json=${d.hasMetaJson ? "有" : "无"}, meta.before-qc=${d.hasMetaBeforeQc ? "有" : "无"}, metadata.yaml=${d.hasMetadataYaml ? "有" : "无"}`],
      ["元数据解析异常", d.metadataParseError]
    ]));

    if (Array.isArray(d.videoTopics) && d.videoTopics.length > 0) {
      const topicCard = document.createElement("section");
      topicCard.className = "detail-card-group";
      const h3 = document.createElement("h3");
      h3.textContent = `全部视频 Topic 明细 (${d.videoTopics.length})`;
      topicCard.appendChild(h3);

      const tbl = document.createElement("table");
      tbl.className = "result-table";
      const th = document.createElement("thead");
      const htr = document.createElement("tr");
      htr.append(
        createPlainHeaderCell("Topic"),
        createPlainHeaderCell("主视频"),
        createPlainHeaderCell("Schema"),
        createPlainHeaderCell("时长"),
        createPlainHeaderCell("帧数")
      );
      th.appendChild(htr);
      tbl.appendChild(th);

      const tb = document.createElement("tbody");
      for (const vt of d.videoTopics) {
        const r = document.createElement("tr");
        createTableCell(r, "Topic", "mono").textContent = vt.topic;
        createTableCell(r, "主视频").textContent = vt.isPrimary ? "是" : "";
        createTableCell(r, "Schema", "mono").textContent = vt.schemaName || "-";
        createTableCell(r, "时长", "tabular mono").textContent = `${(vt.durationNs / 1e9).toFixed(3)}s`;
        createTableCell(r, "帧数", "tabular").textContent = String(vt.frameCount || 0);
        tb.appendChild(r);
      }
      tbl.appendChild(tb);
      topicCard.appendChild(tbl);
      el.epDetailBody.appendChild(topicCard);
    }

    for (const [label, raw] of [["qc_record.json 原文", d.qcRecordRaw], ["meta.json 原文", d.metaJsonRaw], [".qc_upload.json 原文", d.uploadReceiptRaw]]) {
      if (!raw) continue;
      const det = document.createElement("details");
      det.className = "detail-card-group";
      const sum = document.createElement("summary");
      sum.textContent = label;
      const pre = document.createElement("pre");
      pre.className = "raw-json-block mono";
      pre.textContent = raw;
      det.append(sum, pre);
      el.epDetailBody.appendChild(det);
    }
  }

  async function openScheduleModal() {
    el.scheduleError.hidden = true;
    el.scheduleError.textContent = "";
    el.scheduleDialog.showModal();
    try {
      const resp = await fetch("/api/stats/schedules");
      const data = await resp.json();
      if (!resp.ok) {
        throw new Error(dataError(data, resp.status));
      }
      state.scheduleRows = (data.rules || []).map((r) => ({
        workDate: r.workDate || "",
        operatorCode: r.operatorCode || "",
        startText: r.startText || "",
        endText: r.endText || "",
        note: r.note || ""
      }));
      renderScheduleRows();
    } catch (err) {
      el.scheduleError.textContent = err.message || "加载排班失败";
      el.scheduleError.hidden = false;
    }
  }

  function renderScheduleRows() {
    el.scheduleRowsBody.replaceChildren();
    state.scheduleRows.forEach((row, idx) => {
      const tr = document.createElement("tr");

      const makeInputCell = (field, placeholder) => {
        const td = document.createElement("td");
        const inp = document.createElement("input");
        inp.type = "text";
        inp.value = row[field] || "";
        inp.placeholder = placeholder;
        inp.addEventListener("input", () => {
          state.scheduleRows[idx][field] = inp.value;
        });
        td.appendChild(inp);
        return td;
      };

      const actTd = document.createElement("td");
      const delBtn = document.createElement("button");
      delBtn.type = "button";
      delBtn.className = "action-btn action-btn-danger";
      delBtn.textContent = "删除";
      delBtn.addEventListener("click", () => {
        state.scheduleRows.splice(idx, 1);
        renderScheduleRows();
      });
      actTd.appendChild(delBtn);

      tr.append(
        makeInputCell("workDate", "如 2026-12-09"),
        makeInputCell("operatorCode", "如 op01"),
        makeInputCell("startText", "08:00"),
        makeInputCell("endText", "12:00"),
        makeInputCell("note", "备注"),
        actTd
      );
      el.scheduleRowsBody.appendChild(tr);
    });
  }

  async function importSchedule(payload) {
    el.scheduleError.hidden = true;
    try {
      const resp = await fetch("/api/stats/schedules/import", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(payload)
      });
      const data = await resp.json();
      if (!resp.ok) {
        throw new Error(dataError(data, resp.status));
      }
      state.scheduleRows = (data.rules || []).map((r) => ({
        workDate: r.workDate || "",
        operatorCode: r.operatorCode || "",
        startText: r.startText || "",
        endText: r.endText || "",
        note: r.note || ""
      }));
      renderScheduleRows();
      const warnText = Array.isArray(data.warnings) && data.warnings.length ? `（告警: ${data.warnings.join("; ")}）` : "";
      showStatsNotice(`已导入 ${state.scheduleRows.length} 条排班规则${warnText}`);
    } catch (err) {
      el.scheduleError.textContent = err.message || "导入排班失败";
      el.scheduleError.hidden = false;
    }
  }

  async function saveScheduleRows() {
    el.scheduleError.hidden = true;
    try {
      const resp = await fetch("/api/stats/schedules", {
        method: "PUT",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ rules: state.scheduleRows })
      });
      const data = await resp.json();
      if (!resp.ok) {
        throw new Error(dataError(data, resp.status));
      }
      el.scheduleDialog.close("saved");
      showStatsNotice(`已保存 ${(data.rules || []).length} 条排班规则。`);
    } catch (err) {
      el.scheduleError.textContent = err.message || "保存排班失败";
      el.scheduleError.hidden = false;
    }
  }


  function onTabActivated() {
    applyScopeUI();
    void loadStatsDashboard();
    if (state.statsScope === "cloud") {
      startCloudPolling();
    } else {
      stopCloudPolling();
    }
  }

  function onTabDeactivated() {
    stopCloudPolling();
  }

  return {
    bindEvents: bindStatsEvents,
    loadDashboard: loadStatsDashboard,
    runDirectIngest,
    onTabActivated,
    onTabDeactivated
  };
}
