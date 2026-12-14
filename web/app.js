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
    item: "单条层"
  };

  const state = {
    scanResult: null,
    selectedTopic: "",
    filterMode: "all", // all | ok | error
    durationSort: "none", // none | desc | asc
    durationMinSeconds: "",
    durationMaxSeconds: "",
    dirBrowseCurrent: "",
    dirBrowseParent: "",
    dirBrowseIsRoot: true,
    openGroups: new Set(),
    expandedItems: new Set(),
    pendingDelete: null
  };

  const el = {
    envBadge: document.getElementById("envBadge"),
    scanForm: document.getElementById("scanForm"),
    pathInput: document.getElementById("pathInput"),
    browseBtn: document.getElementById("browseBtn"),
    scanBtn: document.getElementById("scanBtn"),
    controlsRow: document.getElementById("controlsRow"),
    topicSelect: document.getElementById("topicSelect"),
    durationSortSelect: document.getElementById("durationSortSelect"),
    minDurationInput: document.getElementById("minDurationInput"),
    maxDurationInput: document.getElementById("maxDurationInput"),
    clearDurationFilterBtn: document.getElementById("clearDurationFilterBtn"),
    filterAllBtn: document.getElementById("filterAllBtn"),
    filterOkBtn: document.getElementById("filterOkBtn"),
    filterErrBtn: document.getElementById("filterErrBtn"),
    countAll: document.getElementById("countAll"),
    countOk: document.getElementById("countOk"),
    countErr: document.getElementById("countErr"),
    bulkActions: document.getElementById("bulkActions"),
    toggleAllGroupsBtn: document.getElementById("toggleAllGroupsBtn"),
    errorBanner: document.getElementById("errorBanner"),
    statusNotice: document.getElementById("statusNotice"),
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
    resultsContainer: document.getElementById("resultsContainer"),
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
    deleteConfirmBtn: document.getElementById("deleteConfirmBtn")
  };

  let noticeTimer = null;

  // 初始化事件与默认配置
  async function init() {
    bindEvents();
    setupDialogLightDismissFallback(el.dirDialog);
    try {
      const resp = await fetch("/api/config");
      if (resp.ok) {
        const cfg = await resp.json();
        const modeText = cfg.defaultWorkers <= 1 ? "顺序扫描" : `并发 ${cfg.defaultWorkers}`;
        el.envBadge.textContent = `${cfg.os} · ${modeText}`;
        if (cfg.defaultRoot) {
          el.pathInput.value = cfg.defaultRoot;
          await runScan(cfg.defaultRoot);
        }
      }
    } catch (_) {
      el.envBadge.textContent = "已连接";
    }
  }

  function bindEvents() {
    el.scanForm.addEventListener("submit", async (evt) => {
      evt.preventDefault();
      await runScan(el.pathInput.value);
    });

    el.topicSelect.addEventListener("change", () => {
      state.selectedTopic = el.topicSelect.value;
      renderResults();
    });

    el.durationSortSelect.addEventListener("change", () => {
      state.durationSort = el.durationSortSelect.value;
      renderResults();
    });

    for (const input of [el.minDurationInput, el.maxDurationInput]) {
      input.addEventListener("input", () => {
        state.durationMinSeconds = el.minDurationInput.value;
        state.durationMaxSeconds = el.maxDurationInput.value;
        renderResults();
      });
    }

    el.clearDurationFilterBtn.addEventListener("click", () => {
      state.durationSort = "none";
      state.durationMinSeconds = "";
      state.durationMaxSeconds = "";
      el.durationSortSelect.value = "none";
      el.minDurationInput.value = "";
      el.maxDurationInput.value = "";
      renderResults();
    });

    for (const btn of [el.filterAllBtn, el.filterOkBtn, el.filterErrBtn]) {
      btn.addEventListener("click", () => {
        state.filterMode = btn.dataset.filter;
        for (const b of [el.filterAllBtn, el.filterOkBtn, el.filterErrBtn]) {
          b.classList.toggle("is-active", b === btn);
        }
        renderResults();
      });
    }

    el.toggleAllGroupsBtn.addEventListener("click", () => {
      const detailsList = el.resultsContainer.querySelectorAll(".group-accordion > details.group-card");
      const expand = el.toggleAllGroupsBtn.getAttribute("aria-expanded") !== "true";
      for (const d of detailsList) {
        d.open = expand;
        const groupName = d.dataset.groupName;
        if (groupName) {
          if (expand) {
            state.openGroups.add(groupName);
          } else {
            state.openGroups.delete(groupName);
          }
        }
      }
      el.toggleAllGroupsBtn.setAttribute("aria-expanded", String(expand));
    });

    el.resultsContainer.addEventListener("toggle", (evt) => {
      const target = evt.target;
      if (!(target instanceof HTMLDetailsElement) || !target.matches(".group-accordion > details.group-card")) {
        return;
      }
      const groupName = target.dataset.groupName;
      if (groupName) {
        if (target.open) {
          state.openGroups.add(groupName);
        } else {
          state.openGroups.delete(groupName);
        }
      }
      syncToggleAllButtonState();
    }, { capture: true });

    el.browseBtn.addEventListener("click", async () => {
      el.dirDialog.showModal();
      const startPath = el.pathInput.value.trim();
      await loadDirectory(startPath, true);
    });

    el.dirDialog.addEventListener("close", () => {
      el.dirDialog.returnValue = "";
    });

    el.dirRootsBtn.addEventListener("click", () => loadDirectory("", false));
    el.dirUpBtn.addEventListener("click", () => loadDirectory(state.dirBrowseParent, false));

    el.dirConfirmBtn.addEventListener("click", async () => {
      if (!state.dirBrowseCurrent) return;
      el.pathInput.value = state.dirBrowseCurrent;
      el.dirDialog.close("confirm");
      await runScan(state.dirBrowseCurrent);
    });

    el.deleteDialog.addEventListener("close", () => {
      el.deleteDialog.returnValue = "";
      el.deleteError.hidden = true;
      el.deleteError.textContent = "";
      el.deleteConfirmBtn.disabled = false;
      el.deleteConfirmBtn.textContent = "确认永久删除";
      state.pendingDelete = null;
    });

    el.deleteConfirmBtn.addEventListener("click", handleConfirmDelete);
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

  async function runScan(rawPath) {
    const path = rawPath.trim();
    if (!path) {
      showError("请输入要统计的目录路径。");
      return;
    }

    showError("");
    showNotice("");
    el.scanBtn.disabled = true;
    el.scanBtn.textContent = "扫描中...";
    el.browseBtn.disabled = true;

    try {
      const resp = await fetch("/api/scan", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ path })
      });
      const data = await resp.json();
      if (!resp.ok) {
        throw new Error(data.error || `请求失败 (${resp.status})`);
      }

      state.scanResult = data;
      state.selectedTopic = data.defaultTopic || (data.availableTopics && data.availableTopics[0]) || "";
      state.filterMode = "all";
      state.durationSort = "none";
      state.durationMinSeconds = "";
      state.durationMaxSeconds = "";
      el.durationSortSelect.value = "none";
      el.minDurationInput.value = "";
      el.maxDurationInput.value = "";
      state.expandedItems.clear();
      state.openGroups.clear();
      if (data.groups && data.groups.length > 0) {
        state.openGroups.add(data.groups[0].name);
      }

      for (const b of [el.filterAllBtn, el.filterOkBtn, el.filterErrBtn]) {
        b.classList.toggle("is-active", b.dataset.filter === "all");
      }

      populateTopicSelect(data.availableTopics || [], state.selectedTopic);
      renderResults();
    } catch (err) {
      showError(err.message || "扫描失败");
    } finally {
      el.scanBtn.disabled = false;
      el.scanBtn.textContent = "开始统计";
      el.browseBtn.disabled = false;
    }
  }

  function populateTopicSelect(topics, selected) {
    el.topicSelect.replaceChildren();
    if (topics.length === 0) {
      const opt = document.createElement("option");
      opt.value = "";
      opt.textContent = "未发现视频 Topic";
      el.topicSelect.appendChild(opt);
      el.topicSelect.disabled = true;
      return;
    }

    el.topicSelect.disabled = false;
    for (const topic of topics) {
      const opt = document.createElement("option");
      opt.value = topic;
      opt.textContent = topic;
      opt.selected = topic === selected;
      el.topicSelect.appendChild(opt);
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

  function isItemAnomaly(item, metric) {
    if (item.status !== "ok") return true;
    if (state.selectedTopic && !metric.hasTopic) return true;
    return false;
  }

  function renderResults() {
    const res = state.scanResult;
    if (!res) return;

    el.controlsRow.hidden = false;
    el.summarySection.hidden = false;
    el.emptyState.hidden = true;
    el.resultsContainer.replaceChildren();

    let totalItems = 0;
    let totalOk = 0;
    let totalErr = 0;
    let totalDurationNs = 0;
    let totalFrames = 0;

    const groups = res.groups || [];
    const groupMetrics = groups.map((g, gIdx) => {
      let gDurNs = 0;
      let gFrames = 0;
      let gOk = 0;
      let gErr = 0;
      const items = g.items || [];
      const evaluated = items.map((item) => {
        const m = evalItemMetric(item, state.selectedTopic);
        const anomaly = isItemAnomaly(item, m);
        if (m.hasTopic) {
          gDurNs += m.durationNs;
          gFrames += m.frameCount;
        }
        if (anomaly) {
          gErr++;
        } else {
          gOk++;
        }
        return { item, metric: m, anomaly };
      });

      totalItems += items.length;
      totalOk += gOk;
      totalErr += gErr;
      totalDurationNs += gDurNs;
      totalFrames += gFrames;

      return { groupIndex: gIdx, group: g, durationNs: gDurNs, frames: gFrames, okCount: gOk, errCount: gErr, evaluated };
    });

    el.countAll.textContent = String(totalItems);
    el.countOk.textContent = String(totalOk);
    el.countErr.textContent = String(totalErr);
    const orderedGroupMetrics = sortByDuration(groupMetrics, (entry) => entry.durationNs);

    el.sumDurationMain.textContent = formatHMS(totalDurationNs);
    const totalSec = totalDurationNs / 1e9;
    el.sumDurationSub.textContent = `${(totalSec / 60).toFixed(1)} 分 · ${totalSec.toFixed(1)} 秒`;
    el.sumLevelText.textContent = `${LEVEL_LABELS[res.level] || res.level} · ${groups.length} 组`;
    const modeLabel = res.workers <= 1 ? "顺序" : `并发 ${res.workers}`;
    el.sumScanMeta.textContent = `${res.elapsedMs} ms · ${modeLabel}`;
    el.sumOkCount.textContent = `${totalOk} / ${totalItems}`;
    el.sumFramesText.textContent = `${totalFrames.toLocaleString()} 帧`;
    el.sumErrCount.textContent = String(totalErr);
    el.sumErrHint.textContent = totalErr > 0 ? "点“异常”排查" : "全部正常";
    el.anomalyCard.classList.toggle("has-anomaly", totalErr > 0);

    if (res.level === "root") {
      el.bulkActions.hidden = false;
      const accordion = document.createElement("section");
      accordion.className = "group-accordion";
      accordion.setAttribute("aria-label", "任务分组统计列表");

      for (const gm of orderedGroupMetrics) {
        accordion.appendChild(buildGroupDetails(gm));
      }
      el.resultsContainer.appendChild(accordion);
      syncToggleAllButtonState();
    } else {
      el.bulkActions.hidden = true;
      for (const gm of orderedGroupMetrics) {
        el.resultsContainer.appendChild(buildFlatBatchCard(gm));
      }
    }
  }

  function sortByDuration(entries, getDuration) {
    if (state.durationSort === "none") return entries;
    return [...entries].sort((left, right) => {
      const leftDuration = getDuration(left);
      const rightDuration = getDuration(right);
      if (leftDuration === rightDuration) return 0;
      const comparison = leftDuration > rightDuration ? 1 : -1;
      return state.durationSort === "desc" ? -comparison : comparison;
    });
  }

  function parseDurationBound(value) {
    const normalized = String(value ?? "").trim();
    if (!normalized) return null;
    const parsed = Number(normalized);
    return Number.isFinite(parsed) && parsed >= 0 ? parsed : null;
  }

  function createDurationPill(durationNs) {
    const pill = document.createElement("span");
    pill.className = "metric-pill is-duration";

    const label = document.createElement("span");
    label.className = "duration-label";
    label.textContent = "累计";

    const value = document.createElement("strong");
    value.className = "duration-value mono tabular";
    value.textContent = formatHMS(durationNs);

    const seconds = document.createElement("span");
    seconds.className = "duration-seconds tabular";
    seconds.textContent = `(${(durationNs / 1e9).toFixed(1)}s)`;

    pill.append(label, value, seconds);
    return pill;
  }

  function syncToggleAllButtonState() {
    const items = el.resultsContainer.querySelectorAll(".group-accordion > details.group-card");
    const allOpen = items.length > 0 && Array.prototype.every.call(items, (d) => d.open);
    el.toggleAllGroupsBtn.setAttribute("aria-expanded", String(allOpen));
  }

  function buildGroupDetails(gm) {
    const details = document.createElement("details");
    details.className = "group-card";
    details.dataset.groupName = gm.group.name;
    details.open = state.openGroups.has(gm.group.name);

    const summary = document.createElement("summary");
    summary.className = "group-summary";

    const nameSpan = document.createElement("span");
    nameSpan.className = "group-name mono";
    nameSpan.textContent = gm.group.name;

    const metrics = document.createElement("span");
    metrics.className = "group-metrics tabular";

    const durPill = createDurationPill(gm.durationNs);

    const countPill = document.createElement("span");
    countPill.className = "metric-pill";
    countPill.textContent = `${gm.okCount}/${(gm.group.items || []).length} 条`;

    metrics.appendChild(durPill);
    metrics.appendChild(countPill);

    if (gm.errCount > 0) {
      const errPill = document.createElement("span");
      errPill.className = "metric-pill is-err";
      errPill.textContent = `异常 ${gm.errCount}`;
      metrics.appendChild(errPill);
    }

    summary.appendChild(nameSpan);
    summary.appendChild(metrics);
    details.appendChild(summary);

    if (gm.group.isEmpty || gm.evaluated.length === 0) {
      const emptyNote = document.createElement("p");
      emptyNote.className = "group-empty-note";
      emptyNote.textContent = "该分组下暂无数据子目录。";
      details.appendChild(emptyNote);
      return details;
    }

    details.appendChild(buildItemsTable(gm));
    return details;
  }

  function buildFlatBatchCard(gm) {
    const card = document.createElement("section");
    card.className = "batch-card";
    card.setAttribute("aria-label", `${gm.group.name} 明细`);

    const header = document.createElement("div");
    header.className = "batch-header";

    const title = document.createElement("h2");
    title.className = "batch-title mono";
    title.textContent = gm.group.name;

    const metrics = document.createElement("div");
    metrics.className = "group-metrics tabular";

    const durPill = createDurationPill(gm.durationNs);
    metrics.appendChild(durPill);

    const countPill = document.createElement("span");
    countPill.className = "metric-pill";
    countPill.textContent = `${gm.okCount}/${(gm.group.items || []).length} 条`;
    metrics.appendChild(countPill);

    if (gm.errCount > 0) {
      const errPill = document.createElement("span");
      errPill.className = "metric-pill is-err";
      errPill.textContent = `异常 ${gm.errCount}`;
      metrics.appendChild(errPill);
    }

    header.appendChild(title);
    header.appendChild(metrics);
    card.appendChild(header);

    if (gm.group.isEmpty || gm.evaluated.length === 0) {
      const emptyNote = document.createElement("p");
      emptyNote.className = "group-empty-note";
      emptyNote.textContent = "该目录下暂无数据条目。";
      card.appendChild(emptyNote);
      return card;
    }

    card.appendChild(buildItemsTable(gm));
    return card;
  }

  function buildItemsTable(gm) {
    const minSeconds = parseDurationBound(state.durationMinSeconds);
    const maxSeconds = parseDurationBound(state.durationMaxSeconds);
    const filteredByStatus = gm.evaluated.filter((entry) => {
      if (state.filterMode === "ok" && entry.anomaly) return false;
      if (state.filterMode === "error" && !entry.anomaly) return false;
      return true;
    });
    const filteredByDuration = filteredByStatus.filter((entry) => {
      if (minSeconds === null && maxSeconds === null) return true;
      if (!entry.metric.hasTopic) return false;
      const seconds = entry.metric.durationNs / 1e9;
      if (minSeconds !== null && seconds < minSeconds) return false;
      if (maxSeconds !== null && seconds > maxSeconds) return false;
      return true;
    });
    const filtered = sortByDuration(filteredByDuration, (entry) => entry.metric.durationNs);

    if (filtered.length === 0) {
      const note = document.createElement("p");
      note.className = "group-empty-note";
      note.textContent = "当前筛选条件下无匹配数据。";
      return note;
    }

    const wrapper = document.createElement("div");
    wrapper.className = "table-wrapper";
    wrapper.tabIndex = 0;
    wrapper.setAttribute("role", "region");
    wrapper.setAttribute("aria-label", `${gm.group.name} 数据明细表`);

    const table = document.createElement("table");
    const thead = document.createElement("thead");
    const headRow = document.createElement("tr");
    const cols = [
      { label: "数据目录", cls: "col-name" },
      { label: "状态", cls: "col-status" },
      { label: "时长", cls: "col-dur" },
      { label: "帧数", cls: "col-frames" },
      { label: "大小", cls: "col-size" },
      { label: "文件 / 说明", cls: "col-note" },
      { label: "操作", cls: "col-actions" }
    ];
    for (const c of cols) {
      const th = document.createElement("th");
      th.scope = "col";
      th.className = c.cls;
      th.textContent = c.label;
      headRow.appendChild(th);
    }
    thead.appendChild(headRow);
    table.appendChild(thead);

    const tbody = document.createElement("tbody");
    for (const entry of filtered) {
      const { item, metric } = entry;
      const isExpanded = state.expandedItems.has(item.path);

      const tr = document.createElement("tr");
      tr.className = "item-row";

      // 目录名列：点击展开/收起详情与操作栏
      const nameTh = document.createElement("th");
      nameTh.scope = "row";
      const nameBtn = document.createElement("button");
      nameBtn.type = "button";
      nameBtn.className = "item-name-btn";
      nameBtn.setAttribute("aria-expanded", String(isExpanded));
      nameBtn.title = `${item.name}（点击展开详情或操作）`;

      const caret = document.createElement("span");
      caret.className = "item-caret";
      caret.setAttribute("aria-hidden", "true");

      const nameText = document.createElement("span");
      nameText.className = "single-line mono item-name-text";
      nameText.textContent = item.name;

      nameBtn.appendChild(caret);
      nameBtn.appendChild(nameText);
      nameTh.appendChild(nameBtn);
      tr.appendChild(nameTh);

      // 状态列
      const statusTd = document.createElement("td");
      statusTd.dataset.label = "状态";
      const badge = document.createElement("span");
      let statusKey = item.status;
      let statusText = STATUS_LABELS[item.status] || item.status;
      if (item.status === "ok" && state.selectedTopic && !metric.hasTopic) {
        statusKey = "no_video_topic";
        statusText = "缺失所选 Topic";
      }
      badge.className = `status-badge status-${statusKey}`;
      badge.textContent = statusText;
      statusTd.appendChild(badge);
      tr.appendChild(statusTd);

      // 时长列
      const durTd = document.createElement("td");
      durTd.dataset.label = "时长";
      durTd.className = "tabular mono";
      durTd.textContent = metric.hasTopic ? `${(metric.durationNs / 1e9).toFixed(1)}s` : "-";
      tr.appendChild(durTd);

      // 帧数列
      const framesTd = document.createElement("td");
      framesTd.dataset.label = "帧数";
      framesTd.className = "tabular";
      framesTd.textContent = metric.hasTopic ? metric.frameCount.toLocaleString() : "-";
      tr.appendChild(framesTd);

      // 大小列
      const sizeTd = document.createElement("td");
      sizeTd.dataset.label = "大小";
      sizeTd.className = "tabular";
      sizeTd.textContent = item.fileSize > 0 ? formatBytes(item.fileSize) : "-";
      tr.appendChild(sizeTd);

      // 文件/说明列
      const noteTd = document.createElement("td");
      noteTd.dataset.label = "文件 / 说明";
      const noteText = item.errorMessage || (item.finFiles && item.finFiles.join(", ")) || "-";
      const noteSpan = document.createElement("span");
      noteSpan.className = "single-line";
      noteSpan.title = noteText;
      noteSpan.textContent = noteText;
      noteTd.appendChild(noteSpan);
      tr.appendChild(noteTd);

      // 行内紧凑操作列：打开文件夹 + 删除（二次确认）
      const actTd = document.createElement("td");
      actTd.dataset.label = "操作";
      const actBox = document.createElement("div");
      actBox.className = "row-actions";

      const openBtn = document.createElement("button");
      openBtn.type = "button";
      openBtn.className = "action-btn";
      openBtn.textContent = "打开";
      openBtn.addEventListener("click", () => openItemFolder(item, openBtn));

      const delBtn = document.createElement("button");
      delBtn.type = "button";
      delBtn.className = "action-btn action-btn-danger";
      delBtn.textContent = "删除";
      delBtn.addEventListener("click", () => requestDeleteItem(gm.groupIndex, item));

      actBox.appendChild(openBtn);
      actBox.appendChild(delBtn);
      actTd.appendChild(actBox);
      tr.appendChild(actTd);

      // 详情展开行：显示完整路径、快捷操作与全部视频 Topic 明细
      const detailRow = buildItemDetailRow(gm.groupIndex, item, isExpanded);
      nameBtn.addEventListener("click", () => {
        const willOpen = detailRow.hidden;
        detailRow.hidden = !willOpen;
        nameBtn.setAttribute("aria-expanded", String(willOpen));
        if (willOpen) {
          state.expandedItems.add(item.path);
        } else {
          state.expandedItems.delete(item.path);
        }
      });

      tbody.appendChild(tr);
      tbody.appendChild(detailRow);
    }

    table.appendChild(tbody);
    wrapper.appendChild(table);
    return wrapper;
  }

  function buildItemDetailRow(groupIndex, item, isExpanded) {
    const detailRow = document.createElement("tr");
    detailRow.className = "item-detail-row";
    detailRow.hidden = !isExpanded;

    const td = document.createElement("td");
    td.colSpan = 7;

    const panel = document.createElement("div");
    panel.className = "detail-panel";

    const bar = document.createElement("div");
    bar.className = "detail-bar";

    const pathCode = document.createElement("code");
    pathCode.className = "detail-path";
    pathCode.textContent = item.path;

    const actions = document.createElement("div");
    actions.className = "detail-actions";

    const openFolderBtn = document.createElement("button");
    openFolderBtn.type = "button";
    openFolderBtn.className = "btn btn-secondary btn-sm";
    openFolderBtn.textContent = "打开文件夹";
    openFolderBtn.addEventListener("click", () => openItemFolder(item, openFolderBtn));

    const deleteItemBtn = document.createElement("button");
    deleteItemBtn.type = "button";
    deleteItemBtn.className = "btn btn-danger btn-sm";
    deleteItemBtn.textContent = "删除数据";
    deleteItemBtn.addEventListener("click", () => requestDeleteItem(groupIndex, item));

    actions.appendChild(openFolderBtn);
    actions.appendChild(deleteItemBtn);
    bar.appendChild(pathCode);
    bar.appendChild(actions);
    panel.appendChild(bar);

    const topics = item.videoTopics || [];
    if (topics.length > 0) {
      const list = document.createElement("ul");
      list.className = "sub-topic-list";
      for (const vt of topics) {
        const li = document.createElement("li");
        li.className = "sub-topic-item";

        const left = document.createElement("code");
        left.textContent = vt.topic;

        const right = document.createElement("span");
        right.className = "tabular";
        const sec = (vt.durationNs || 0) / 1e9;
        const fps = sec > 0 && vt.frameCount > 1 ? ` · ${(vt.frameCount / sec).toFixed(2)} fps` : "";
        right.textContent = `${sec.toFixed(1)}s · ${vt.frameCount} 帧${fps}`;

        li.appendChild(left);
        li.appendChild(right);
        list.appendChild(li);
      }
      panel.appendChild(list);
    }

    td.appendChild(panel);
    detailRow.appendChild(td);
    return detailRow;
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
          rootPath: state.scanResult.rootPath,
          level: state.scanResult.level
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
      state.expandedItems.delete(path);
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

  function formatHMS(ns) {
    const totalSec = Math.max(0, ns / 1e9);
    const hours = Math.floor(totalSec / 3600);
    const mins = Math.floor((totalSec % 3600) / 60);
    const secs = totalSec % 60;
    const hh = String(hours).padStart(2, "0");
    const mm = String(mins).padStart(2, "0");
    const ss = secs.toFixed(1).padStart(4, "0");
    return `${hh}:${mm}:${ss}`;
  }

  function formatBytes(bytes) {
    const units = ["B", "KB", "MB", "GB", "TB"];
    let val = bytes;
    let idx = 0;
    while (val >= 1024 && idx < units.length - 1) {
      val /= 1024;
      idx++;
    }
    return `${val.toFixed(idx === 0 ? 0 : 2)} ${units[idx]}`;
  }

  init();
})();
