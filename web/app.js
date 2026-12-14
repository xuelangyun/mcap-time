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
    selectedGroupIndex: null,
    dirBrowseCurrent: "",
    dirBrowseParent: "",
    dirBrowseIsRoot: true,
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
    deleteConfirmBtn: document.getElementById("deleteConfirmBtn"),
    videoDialog: document.getElementById("videoDialog"),
    videoTitle: document.getElementById("videoTitle"),
    videoImage: document.getElementById("videoImage"),
    videoStatus: document.getElementById("videoStatus")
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

    el.resultsContainer.addEventListener("click", (evt) => {
      const groupButton = evt.target.closest("[data-group-index]");
      if (!groupButton) return;
      const index = Number(groupButton.dataset.groupIndex);
      state.selectedGroupIndex = state.selectedGroupIndex === index ? null : index;
      renderResults();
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
      state.selectedGroupIndex = null;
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

    el.videoDialog.addEventListener("close", () => {
      el.videoImage.removeAttribute("src");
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
    const groupMetrics = groups.map((group, groupIndex) => {
      let durationNs = 0;
      let frames = 0;
      let okCount = 0;
      let errCount = 0;
      const evaluated = (group.items || []).map((item) => {
        const metric = evalItemMetric(item, state.selectedTopic);
        const anomaly = isItemAnomaly(item, metric);
        if (metric.hasTopic) {
          durationNs += metric.durationNs;
          frames += metric.frameCount;
        }
        if (anomaly) errCount++;
        else okCount++;
        return { item, metric, anomaly, groupIndex, groupName: group.name };
      });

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
        evaluated
      };
    });

    el.countAll.textContent = String(totalItems);
    el.countOk.textContent = String(totalOk);
    el.countErr.textContent = String(totalErr);

    el.sumDurationMain.textContent = formatHMS(totalDurationNs);
    const totalSec = totalDurationNs / 1e9;
    el.sumDurationSub.textContent = `${(totalSec / 60).toFixed(1)} 分 · ${totalSec.toFixed(1)} 秒`;
    el.sumLevelText.textContent = `${LEVEL_LABELS[res.level] || res.level} · ${groups.length} 组`;
    const modeLabel = res.workers <= 1 ? "顺序" : `并发 ${res.workers}`;
    el.sumScanMeta.textContent = `${res.elapsedMs} ms · ${modeLabel}`;
    el.sumOkCount.textContent = `${totalOk} / ${totalItems}`;
    el.sumFramesText.textContent = `${totalFrames.toLocaleString()} 帧`;
    el.sumErrCount.textContent = String(totalErr);
    el.sumErrHint.textContent = totalErr > 0 ? "点“异常”筛选" : "全部正常";
    el.anomalyCard.classList.toggle("has-anomaly", totalErr > 0);

    if (res.level === "root" && groupMetrics.length > 0) {
      el.resultsContainer.appendChild(buildGroupOverview(groupMetrics));
    }

    const minSeconds = parseDurationBound(state.durationMinSeconds);
    const maxSeconds = parseDurationBound(state.durationMaxSeconds);
    const allEntries = groupMetrics
      .filter((groupMetric) => state.selectedGroupIndex === null || groupMetric.groupIndex === state.selectedGroupIndex)
      .flatMap((groupMetric) => groupMetric.evaluated);

    if (state.selectedGroupIndex !== null) {
      const selectedGroup = groups[state.selectedGroupIndex];
      const detailHeading = document.createElement("div");
      detailHeading.className = "results-section-heading detail-section-heading";
      const label = document.createElement("span");
      label.textContent = selectedGroup ? `分组明细：${selectedGroup.name}` : "分组明细";
      detailHeading.appendChild(label);
      const clearGroup = document.createElement("button");
      clearGroup.type = "button";
      clearGroup.className = "action-btn";
      clearGroup.textContent = "显示全部分组";
      clearGroup.addEventListener("click", () => {
        state.selectedGroupIndex = null;
        renderResults();
      });
      detailHeading.appendChild(clearGroup);
      el.resultsContainer.appendChild(detailHeading);
    }

    const filteredEntries = allEntries.filter((entry) => {
      if (state.filterMode === "ok" && entry.anomaly) return false;
      if (state.filterMode === "error" && !entry.anomaly) return false;

      if (minSeconds !== null || maxSeconds !== null) {
        if (!entry.metric.hasTopic) return false;
        const seconds = entry.metric.durationNs / 1e9;
        if (minSeconds !== null && seconds < minSeconds) return false;
        if (maxSeconds !== null && seconds > maxSeconds) return false;
      }
      return true;
    });
    const orderedEntries = sortByDuration(filteredEntries, (entry) => entry.metric.durationNs);

    if (orderedEntries.length === 0) {
      const note = document.createElement("p");
      note.className = "results-empty-note";
      note.textContent = "当前筛选条件下无匹配数据。";
      el.resultsContainer.appendChild(note);
      return;
    }

    el.resultsContainer.appendChild(buildResultsTable(orderedEntries));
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

  function createTableCell(row, label, className = "") {
    const cell = document.createElement("td");
    cell.dataset.label = label;
    if (className) cell.className = className;
    row.appendChild(cell);
    return cell;
  }

  function buildGroupOverview(groupMetrics) {
    const section = document.createElement("section");
    section.className = "group-overview";
    section.setAttribute("aria-label", "分组累计时长");

    const heading = document.createElement("div");
    heading.className = "results-section-heading";
    heading.textContent = "分组汇总";
    section.appendChild(heading);

    const wrapper = document.createElement("div");
    wrapper.className = "table-wrapper result-table-wrapper overview-table-wrapper";

    const table = document.createElement("table");
    table.className = "result-table overview-table";
    table.innerHTML = "<thead><tr><th class='overview-name'>分组</th><th class='overview-duration'>累计时长</th><th class='overview-size'>总大小</th><th class='overview-count'>正常 / 总数</th><th class='overview-error'>异常</th></tr></thead>";

    const tbody = document.createElement("tbody");
    const orderedGroups = sortByDuration(groupMetrics, (entry) => entry.durationNs);
    for (const entry of orderedGroups) {
      const row = document.createElement("tr");
      const nameCell = createTableCell(row, "分组", "mono single-line");
      const groupButton = document.createElement("button");
      groupButton.type = "button";
      groupButton.className = "group-select-btn";
      groupButton.dataset.groupIndex = String(entry.groupIndex);
      groupButton.setAttribute("aria-pressed", String(state.selectedGroupIndex === entry.groupIndex));
      groupButton.textContent = entry.group.name;
      groupButton.title = `点击查看 ${entry.group.name} 的明细`;
      nameCell.appendChild(groupButton);
      row.classList.toggle("is-selected-group", state.selectedGroupIndex === entry.groupIndex);

      const durationCell = createTableCell(row, "累计时长", "tabular mono duration-cell");
      durationCell.textContent = formatHMS(entry.durationNs);

      const sizeCell = createTableCell(row, "总大小", "tabular count-cell");
      const totalSize = (entry.group.items || []).reduce((sum, item) => sum + (Number(item.fileSize) || 0), 0);
      sizeCell.textContent = totalSize > 0 ? formatBytes(totalSize) : "-";

      const countCell = createTableCell(row, "正常 / 总数", "tabular count-cell");
      countCell.textContent = `${entry.okCount} / ${(entry.group.items || []).length}`;

      const errorCell = createTableCell(row, "异常", "tabular count-cell");
      errorCell.textContent = String(entry.errCount);
      if (entry.errCount > 0) errorCell.classList.add("text-error");

      tbody.appendChild(row);
    }
    table.appendChild(tbody);
    wrapper.appendChild(table);
    section.appendChild(wrapper);
    return section;
  }

  function buildResultsTable(entries) {
    const wrapper = document.createElement("div");
    wrapper.className = "table-wrapper result-table-wrapper";
    wrapper.tabIndex = 0;
    wrapper.setAttribute("role", "region");
    wrapper.setAttribute("aria-label", "MCAP 数据明细");

    const table = document.createElement("table");
    table.className = "result-table detail-table";
    table.innerHTML = "<thead><tr><th class='col-group'>分组</th><th class='col-name'>数据目录</th><th class='col-status'>状态</th><th class='col-dur'>时长</th><th class='col-frames'>帧数</th><th class='col-size'>大小</th><th class='col-note'>Topic / 文件说明</th><th class='col-actions'>操作</th></tr></thead>";

    const tbody = document.createElement("tbody");
    for (const entry of entries) {
      const { item, metric, groupIndex, groupName } = entry;
      const row = document.createElement("tr");
      row.className = "result-row";

      const groupCell = createTableCell(row, "分组", "mono single-line");
      groupCell.textContent = groupName || "-";
      groupCell.title = groupName || "";

      const nameCell = createTableCell(row, "数据目录", "mono");
      const nameText = document.createElement("span");
      nameText.className = "single-line result-item-name";
      nameText.textContent = item.name;
      nameText.title = item.path;
      nameCell.appendChild(nameText);

      const statusCell = createTableCell(row, "状态");
      const badge = document.createElement("span");
      let statusKey = item.status;
      let statusText = STATUS_LABELS[item.status] || item.status;
      if (item.status === "ok" && state.selectedTopic && !metric.hasTopic) {
        statusKey = "no_video_topic";
        statusText = "缺失所选 Topic";
      }
      badge.className = `status-badge status-${statusKey}`;
      badge.textContent = statusText;
      statusCell.appendChild(badge);

      const durationCell = createTableCell(row, "时长", "tabular mono duration-cell");
      durationCell.textContent = metric.hasTopic ? `${(metric.durationNs / 1e9).toFixed(1)}s` : "-";

      const framesCell = createTableCell(row, "帧数", "tabular count-cell");
      framesCell.textContent = metric.hasTopic ? metric.frameCount.toLocaleString() : "-";

      const sizeCell = createTableCell(row, "大小", "tabular count-cell");
      sizeCell.textContent = item.fileSize > 0 ? formatBytes(item.fileSize) : "-";

      const noteCell = createTableCell(row, "Topic / 文件说明", "topic-note-cell");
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

      const actionsCell = createTableCell(row, "操作");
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
    wrapper.appendChild(table);
    return wrapper;
  }

  function shortTopicName(topic) {
    const lower = topic.toLowerCase();
    if (lower === "/cam_arm_l/color/video" || lower.includes("left_color") || lower.includes("left_eye")) return "左眼";
    if (lower.includes("right_color") || lower.includes("right_eye")) return "右眼";
    if (lower.includes("left_arm")) return "左臂";
    if (lower.includes("right_arm")) return "右臂";
    if (lower.includes("head")) return "头部";
    return topic.split("/").filter(Boolean).slice(-2).join("/");
  }

  function playItemTopic(item, topic) {
    const finFiles = Array.isArray(item.finFiles) ? item.finFiles : [];
    if (finFiles.length === 0) {
      showError("该目录没有可播放的 FIN.mcap 文件。");
      return;
    }
    const fileName = finFiles.find((name) => name === "FIN.mcap") || finFiles[0];
    const filePath = item.path.replace(/[\\/]+$/, "") + (item.path.includes("\\\\") ? "\\\\" : "/") + fileName;
    const url = `/api/video/play?file=${encodeURIComponent(filePath)}&topic=${encodeURIComponent(topic)}`;
    el.videoTitle.textContent = `${shortTopicName(topic)} · ${item.name}`;
    el.videoStatus.textContent = "正在读取 MCAP 视频流…";
    el.videoImage.onerror = () => {
      el.videoStatus.textContent = "视频流读取失败，检查该 Topic 是否为 CompressedImage 格式。";
    };
    el.videoImage.onload = () => {
      el.videoStatus.textContent = `正在播放：${topic}`;
    };
    el.videoImage.src = url;
    el.videoDialog.showModal();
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
