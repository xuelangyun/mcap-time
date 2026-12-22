import { createTableCell, createPlainHeaderCell } from "./core/dom.js";

/**
 * 目录扫描结果计算与渲染控制器。
 * 将扫描指标计算、分组汇总、明细筛选和表格 DOM 生成从页面入口解耦。
 */
export function createScanResultsController({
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
}) {
  const collator = new Intl.Collator(undefined, { numeric: true, sensitivity: "base" });

  // 将明细表构建拆成小批次，避免大量 DOM 节点在单个任务中阻塞主线程。
  let detailRenderVersion = 0;

  async function yieldToMain() {
    if (typeof globalThis.scheduler?.yield === "function") {
      await globalThis.scheduler.yield();
      return;
    }
    await new Promise((resolve) => setTimeout(resolve, 0));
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

  // 获取单条明细归属的操作日期（按天 YYYY-MM-DD，缺失时归为未知日期）
  function getItemDateKey(item) {
    const d = String(item?.operateDate || "").trim();
    return d || "未知日期";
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
    state.selectedDate = "";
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
    const renderVersion = ++detailRenderVersion;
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
      let passCount = 0;
      let failCount = 0;
      let pendingCount = 0;
      let passDurationNs = 0;
      let failDurationNs = 0;
      let pendingDurationNs = 0;
      let uploadedCount = 0;
      let uploadedDurationNs = 0;

      const groups = res.groups || [];
      const allEntries = [];
      const dateMap = new Map();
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
            passCount++;
            passDurationNs += itemDuration;
          } else if (qcStatus === "fail") {
            operatorMetric.failDurationNs += itemDuration;
            operatorMetric.failSize += fileSize;
            operatorMetric.failCount++;
            failCount++;
            failDurationNs += itemDuration;
          } else {
            operatorMetric.pendingCount++;
            pendingCount++;
            pendingDurationNs += itemDuration;
          }
          if (item.qcInfo?.uploaded) {
            uploadedCount++;
            uploadedDurationNs += itemDuration;
          }

          const dateKey = getItemDateKey(item);
          let dateStat = dateMap.get(dateKey);
          if (!dateStat) {
            dateStat = {
              dateKey,
              itemCount: 0,
              durationNs: 0,
              passCount: 0,
              failCount: 0,
              pendingCount: 0
            };
            dateMap.set(dateKey, dateStat);
          }
          dateStat.itemCount++;
          dateStat.durationNs += itemDuration;
          if (qcStatus === "pass") dateStat.passCount++;
          else if (qcStatus === "fail") dateStat.failCount++;
          else dateStat.pendingCount++;

          if (anomaly) {
            errCount++;
            operatorMetric.errCount++;
          } else {
            okCount++;
            operatorMetric.okCount++;
          }
          const entry = { item, metric, anomaly, groupIndex, groupName: group.name };
          allEntries.push(entry);
          return entry;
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

      const dateSummaries = [...dateMap.values()].sort((a, b) => {
        if (a.dateKey === "未知日期") return 1;
        if (b.dateKey === "未知日期") return -1;
        return a.dateKey.localeCompare(b.dateKey);
      });

      metricsCache = {
        scanResult: res,
        selectedTopic: state.selectedTopic,
        totalItems,
        totalOk,
        totalErr,
        totalDurationNs,
        totalFrames,
        passCount,
        failCount,
        pendingCount,
        passDurationNs,
        failDurationNs,
        pendingDurationNs,
        uploadedCount,
        uploadedDurationNs,
        dateSummaries,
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
      passCount,
      failCount,
      pendingCount,
      passDurationNs,
      failDurationNs,
      pendingDurationNs,
      uploadedCount,
      uploadedDurationNs,
      dateSummaries,
      groupMetrics
    } = metricsCache;

    const inspectedCount = passCount + failCount;
    const inspectedPassRate = inspectedCount > 0 ? (passCount * 100) / inspectedCount : 0;
    const modeLabel = res.workers <= 1 ? "顺序" : `并发 ${res.workers}`;

    el.sumDurationMain.textContent = formatHMS(totalDurationNs);
    el.sumDurationSub.textContent = `${totalItems} 条 · ${(totalDurationNs / 1e9).toFixed(1)} 秒`;
    el.summarySection.title = `${LEVEL_LABELS[res.level] || res.level} · ${groupMetrics.length} 组 · 有效 ${totalOk}/${totalItems} · 异常 ${totalErr} · ${totalFrames.toLocaleString()} 帧 · ${res.elapsedMs} ms (${modeLabel})`;
    el.sumPassDuration.textContent = formatHMS(passDurationNs);
    el.sumPassSub.textContent = `${passCount} 条 · 已质检合格率 ${inspectedPassRate.toFixed(1)}%`;
    el.sumFailDuration.textContent = formatHMS(failDurationNs);
    el.sumFailSub.textContent = `${failCount} 条`;
    el.sumPendingDuration.textContent = formatHMS(pendingDurationNs);
    el.sumPendingSub.textContent = `${pendingCount} 条`;
    el.sumUploadedDuration.textContent = formatHMS(uploadedDurationNs);
    el.sumUploadedSub.textContent = `${uploadedCount} 条`;
    renderScanDates(dateSummaries);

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

    let detailOkCount = 0;
    const filteredEntries = [];
    const statusFilter = state.detailStatusFilter;
    const filterMode = state.filterMode;
    const qcFilter = state.detailQcFilter;
    const uploadFilter = state.detailUploadFilter;
    const selectedDate = state.selectedDate;
    const hasDurationBound = minSeconds !== null || maxSeconds !== null;

    // 一次遍历同时完成未筛选状态计数与明细过滤，避免扫描两遍同一数组。
    for (const entry of allEntries) {
      if (!entry.anomaly) detailOkCount++;

      if (selectedDate && getItemDateKey(entry.item) !== selectedDate) continue;

      if (statusFilter === "ok") {
        if (entry.anomaly) continue;
      } else if (statusFilter !== "") {
        if (getItemStatusKey(entry.item, entry.metric) !== statusFilter) continue;
      } else if (
        (filterMode === "ok" && entry.anomaly)
        || (filterMode === "error" && !entry.anomaly)
      ) {
        continue;
      }

      const qcStatus = entry.item.qcInfo?.qcStatus || "pending";
      if (qcFilter && qcStatus !== qcFilter) continue;

      const uploaded = Boolean(entry.item.qcInfo?.uploaded);
      if (uploadFilter === "yes" && !uploaded) continue;
      if (uploadFilter === "no" && uploaded) continue;

      if (hasDurationBound) {
        if (!entry.metric.hasTopic) continue;
        const seconds = entry.metric.durationNs / 1e9;
        if (minSeconds !== null && seconds < minSeconds) continue;
        if (maxSeconds !== null && seconds > maxSeconds) continue;
      }

      filteredEntries.push(entry);
    }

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
    if (selectedDate) {
      el.detailHeadingText.textContent += ` · 日期 ${selectedDate}`;
    }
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

    void buildResultsTable(orderedEntries, renderVersion).then((tableWrapper) => {
      if (tableWrapper && renderVersion === detailRenderVersion) {
        el.detailTableContainer.appendChild(tableWrapper);
      }
    }).catch((err) => {
      if (renderVersion !== detailRenderVersion || err?.name === "AbortError") return;
      el.errorBanner.textContent = err.message || "明细表渲染失败";
      el.errorBanner.hidden = false;
    });
  }

  // 渲染「选择目录」右侧的按天日期标签，悬停展示明细并支持点击按天过滤
  function renderScanDates(dateSummaries) {
    el.scanDatesList.replaceChildren();
    if (!dateSummaries || dateSummaries.length === 0) {
      el.scanDatesSection.hidden = true;
      return;
    }
    el.scanDatesSection.hidden = false;
    const knownDayCount = dateSummaries.filter((d) => d.dateKey !== "未知日期").length;
    el.scanDatesLabel.textContent = knownDayCount > 0 ? `统计日期 (${knownDayCount}天)` : "统计日期";

    for (const ds of dateSummaries) {
      const btn = document.createElement("button");
      btn.type = "button";
      btn.className = "scan-date-chip mono";
      btn.dataset.scanDate = ds.dateKey;
      const isActive = state.selectedDate === ds.dateKey;
      btn.classList.toggle("is-active", isActive);
      btn.setAttribute("aria-pressed", String(isActive));
      btn.textContent = ds.dateKey;
      btn.title = `日期 ${ds.dateKey}：共 ${ds.itemCount} 条（合格 ${ds.passCount} / 不合格 ${ds.failCount} / 待检 ${ds.pendingCount}），时长 ${formatHMS(ds.durationNs)}；点击按此日期筛选明细`;
      el.scanDatesList.appendChild(btn);
    }
  }

  function sortByDuration(entries, getDuration, direction) {
    if (direction !== "ascending" && direction !== "descending") return entries;
    const factor = direction === "ascending" ? 1 : -1;
    // 调用方传入的是本次渲染新建的数组，可原地排序以省去一次大数组复制。
    entries.sort((left, right) => {
      const leftDuration = getDuration(left);
      const rightDuration = getDuration(right);
      if (leftDuration === rightDuration) return 0;
      const comparison = leftDuration > rightDuration ? 1 : -1;
      return factor * comparison;
    });
    return entries;
  }

  function parseDurationBound(value) {
    const normalized = String(value ?? "").trim();
    if (!normalized) return null;
    const parsed = Number(normalized);
    return Number.isFinite(parsed) && parsed >= 0 ? parsed : null;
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

    const prefersReducedMotion = Boolean(
      window.matchMedia?.("(prefers-reduced-motion: reduce)")?.matches
    );
    if (!prefersReducedMotion && orderedRows.length <= 200 && typeof table.startViewTransition === "function") {
      // 仅在排序过渡期间临时开启行级 view-transition-name，避免常规浏览和大表常驻命名开销。
      const seq = Number(table.dataset.sortTransitionSeq || 0) + 1;
      table.dataset.sortTransitionSeq = String(seq);
      table.classList.add("is-sorting-transition");
      const cleanup = () => {
        if (table.dataset.sortTransitionSeq === String(seq)) {
          table.classList.remove("is-sorting-transition");
        }
      };
      try {
        const transition = table.startViewTransition(applyOrder);
        if (transition?.finished && typeof transition.finished.finally === "function") {
          transition.finished.catch(() => {}).finally(cleanup);
        } else {
          cleanup();
        }
      } catch (_) {
        cleanup();
        applyOrder();
      }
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

    // 明确分配七列宽度，避免内容驱动布局导致数值列相互挤压。
    const columnWidths = ["22%", "10%", "16%", "18%", "18%", "10%", "6%"];
    const colgroup = document.createElement("colgroup");
    for (const width of columnWidths) {
      const col = document.createElement("col");
      col.style.width = width;
      colgroup.appendChild(col);
    }
    table.appendChild(colgroup);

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

  async function buildResultsTable(entries, renderVersion) {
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
    const rowFragment = document.createDocumentFragment();

    // 操作按钮统一由 tbody 处理，避免每条数据创建多个闭包监听器。
    tbody.addEventListener("click", (evt) => {
      const button = evt.target.closest?.("button[data-action]");
      if (!button || !tbody.contains(button)) return;

      const entryIndex = Number(button.dataset.entryIndex);
      if (!Number.isInteger(entryIndex)) return;
      const entry = entries[entryIndex];
      if (!entry) return;

      switch (button.dataset.action) {
        case "play-topic":
          playItemTopic(entry.item, button.dataset.topic || "");
          break;
        case "open-folder":
          void openItemFolder(entry.item, button);
          break;
        case "delete-item":
          requestDeleteItem(entry.groupIndex, entry.item);
          break;
      }
    });

    for (let entryIndex = 0; entryIndex < entries.length; entryIndex++) {
      const entry = entries[entryIndex];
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
        playButton.dataset.action = "play-topic";
        playButton.dataset.entryIndex = String(entryIndex);
        playButton.dataset.topic = topic.topic;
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
      openButton.dataset.action = "open-folder";
      openButton.dataset.entryIndex = String(entryIndex);

      const deleteButton = document.createElement("button");
      deleteButton.type = "button";
      deleteButton.className = "action-btn action-btn-danger";
      deleteButton.textContent = "删除";
      deleteButton.title = "永久删除数据目录";
      deleteButton.dataset.action = "delete-item";
      deleteButton.dataset.entryIndex = String(entryIndex);

      actions.append(openButton, deleteButton);
      actionsCell.appendChild(actions);
      rowFragment.appendChild(row);

      // 每 50 行提交一批，并让出主线程处理用户输入与绘制。
      if ((entryIndex + 1) % 50 === 0 || entryIndex + 1 === entries.length) {
        tbody.appendChild(rowFragment);
        if (entryIndex + 1 < entries.length) {
          await yieldToMain();
          if (renderVersion !== detailRenderVersion) return null;
        }
      }
    }

    table.appendChild(tbody);
    attachTableSortBehavior(table, "detailDurationSort");
    wrapper.appendChild(table);
    return wrapper;
  }


  return {
    renderResults,
    resetDetailFilters,
    syncDetailFilterChips
  };
}
