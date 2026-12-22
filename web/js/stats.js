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

  function bindStatsEvents() {
    el.statsIngestBtn.addEventListener("click", async () => {
      state.dirBrowsePurpose = "stats_ingest";
      el.dirConfirmBtn.textContent = "扫描此目录并入库";
      el.dirDialog.showModal();
      await loadDirectory(state.paths[state.paths.length - 1] || "", true, {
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
      window.location.href = `/api/stats/export/report.xlsx?${buildFilterQuery()}`;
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
    el.statsKeywordInput.value = state.statsFilter.keyword;
    updateMoreFilterBadge();
  }

  function updateMoreFilterBadge() {
    if (!el.statsMoreFilterBadge) return;
    const f = state.statsFilter;
    const count = [f.taskCode, f.qcStatus, f.scanStatus, f.uploaded].filter(Boolean).length;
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
    if (f.keyword) params.set("keyword", f.keyword);
    if (f.onlyUncovered) params.set("onlyUncovered", "1");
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

  async function loadStatsDashboard() {
    state.statsLoadedOnce = true;
    showStatsError("");
    await Promise.all([loadStatsSummary(), loadEpisodesList()]);
  }

  async function loadStatsSummary() {
    summaryRequestController?.abort();
    const controller = new AbortController();
    summaryRequestController = controller;
    try {
      const resp = await fetch(`/api/stats/summary?${buildFilterQuery()}`, {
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

      populateFilterSelects(data.options || {});
      renderOperatorsTable(data.operators || []);
      renderStatsScheduleBanner(kpi.scheduleUncoveredCount || 0);
      el.clearOperatorDrillBtn.hidden = !state.statsFilter.operatorCode;
    } catch (err) {
      if (err.name === "AbortError") return;
      showStatsError(err.message || "加载汇总数据失败");
    } finally {
      if (summaryRequestController === controller) {
        summaryRequestController = null;
      }
    }
  }

  function populateFilterSelects(options) {
    const refill = (selectEl, defaultLabel, items, getValue, getLabel, currentVal) => {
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
  }

  function renderOperatorsTable(rows) {
    el.operatorsSummaryContainer.replaceChildren();
    if (!rows.length) {
      const note = document.createElement("p");
      note.className = "results-empty-note";
      note.textContent = "暂无已入库统计数据，请先点击「扫描磁盘入库」或在「目录扫描」中开启「同步入库」。";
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
  }

  async function loadEpisodesList() {
    episodesRequestController?.abort();
    const controller = new AbortController();
    episodesRequestController = controller;
    try {
      const qs = buildFilterQuery();
      const url = `/api/stats/episodes?${qs}&sortBy=${encodeURIComponent(state.statsSortBy)}&sortOrder=${encodeURIComponent(state.statsSortOrder)}&page=${state.statsPage}&pageSize=${state.statsPageSize}`;
      const resp = await fetch(url, { signal: controller.signal });
      const data = await resp.json();
      if (!resp.ok) {
        throw new Error(data.error || `查询明细失败 (${resp.status})`);
      }

      state.statsTotalEpisodes = Number(data.total || 0);
      const opLabel = state.statsFilter.operatorCode ? `（人员: ${state.statsFilter.operatorCode}）` : "";
      el.statsEpisodesHeading.textContent = `单条数据明细${opLabel} · 共 ${state.statsTotalEpisodes} 条`;
      renderEpisodesTable(data.items || []);

      const totalPages = Math.max(1, Math.ceil(state.statsTotalEpisodes / state.statsPageSize));
      el.episodesPagination.hidden = state.statsTotalEpisodes === 0;
      el.episodesPageInfo.textContent = `第 ${state.statsPage} / ${totalPages} 页（每页 ${state.statsPageSize} 条）`;
      el.epPrevPageBtn.disabled = state.statsPage <= 1;
      el.epNextPageBtn.disabled = state.statsPage >= totalPages;
    } catch (err) {
      if (err.name === "AbortError") return;
      showStatsError(err.message || "加载单条明细失败");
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

  function renderEpisodesTable(items) {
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
    wrapper.setAttribute("aria-label", "单条数据明细表");

    const table = document.createElement("table");
    table.className = "result-table episodes-table";

    // 明确分配十列宽度，总和为 100%，让各列按信息量而不是内容长度争抢宽度。
    const columnWidths = ["15%", "9%", "12%", "11%", "10%", "12%", "12%", "7%", "6%", "6%"];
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
      createPlainHeaderCell("质检与上传", "ep-col-qc"),
      createPlainHeaderCell("主视频时长", "ep-col-dur"),
      createPlainHeaderCell("上传时间", "ep-col-upload-time"),
      createPlainHeaderCell("质检员", "ep-col-inspector"),
      createPlainHeaderCell("文件大小", "ep-col-size"),
      createPlainHeaderCell("操作", "ep-col-actions")
    );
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
      opCell.appendChild(opGroup);

      const qcCell = createTableCell(tr, "质检与上传", "ep-col-qc");
      const qcGroup = document.createElement("div");
      qcGroup.className = "badge-group";
      const qcBadge = document.createElement("span");
      qcBadge.className = `qc-badge qc-${item.qcStatus || "pending"}`;
      qcBadge.textContent = QC_LABELS[item.qcStatus] || item.qcStatus || "待质检";
      qcGroup.appendChild(qcBadge);
      if (item.uploaded) {
        const up = document.createElement("span");
        up.className = "upload-tag";
        up.textContent = "已上传";
        qcGroup.appendChild(up);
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
      const resp = await fetch(`/api/stats/episodes/${encodeURIComponent(episodeID)}`, {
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


  return {
    bindEvents: bindStatsEvents,
    loadDashboard: loadStatsDashboard,
    runDirectIngest
  };
}
