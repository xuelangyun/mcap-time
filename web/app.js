import { formatHMS, formatBytes } from "./js/core/format.js";
import { createScanResultsController } from "./js/scan.js";
import { createVideoController } from "./js/video.js";
import { STATUS_LABELS, LEVEL_LABELS, QC_LABELS, OP_SOURCE_LABELS, state, el } from "./js/app/context.js";
import { createDirectoryBrowser } from "./js/app/directory-browser.js";
import { createUpdaterController } from "./js/updater.js";

let noticeTimer = null;
let statsController = null;
let statsControllerPromise = null;
let uploadController = null;
let uploadControllerPromise = null;
let netdiskController = null;
let netdiskControllerPromise = null;
let detailRenderPending = false;

const videoController = createVideoController({ el, showError });

const scanResults = createScanResultsController({
  state,
  el,
  STATUS_LABELS,
  LEVEL_LABELS,
  QC_LABELS,
  OP_SOURCE_LABELS,
  formatHMS,
  formatBytes,
  isPlayableTopic: videoController.isPlayableTopic,
  shortTopicName: videoController.shortTopicName,
  playItemTopic: videoController.playItemTopic,
  openItemFolder,
  requestDeleteItem
});

const directoryBrowser = createDirectoryBrowser({
  state,
  el,
  onDiskEjected: ({ targetPaths, diskLabels, message }) => {
    removeScanPathsForEjectedDisks(targetPaths, diskLabels);
    if (message) showNotice(message);
  }
});
const loadDirectory = directoryBrowser.loadDirectory;

const updaterController = createUpdaterController({
  el,
  formatBytes,
  getPageBusyReason: () => {
    if (el.scanBtn?.disabled) return "正在执行目录统计扫描";
    if (el.uploadQcDialog?.open) return "正在进行手动质检";
    return "";
  },
  onBeforeRestart: () => {
    if (el.videoDialog?.open) {
      el.videoDialog.close();
    } else {
      videoController.cancel();
    }
    uploadController?.closeQcDialog?.();
    uploadController?.closeEvents?.();
    netdiskController?.closeEvents?.();
  }
});

// 初始化事件与默认配置
async function init() {
  bindEvents();
  setupDialogLightDismissFallback(el.dirDialog);
  setupDialogLightDismissFallback(el.episodeDetailDialog);
  setupDialogLightDismissFallback(el.scheduleDialog);
  setupDialogLightDismissFallback(el.uploadSettingsDialog);
  setupDialogLightDismissFallback(el.uploadOssConfigDialog);
  setupDialogLightDismissFallback(el.netdiskSettingsDialog);
  setupDialogLightDismissFallback(el.updateDialog);
  void updaterController.init();

  let shouldRunDefaultScan = false;
  try {
    const resp = await fetch("/api/config", { cache: "no-store" });
    if (!resp.ok) {
      throw new Error(`读取配置失败 (${resp.status})`);
    }
    const cfg = await resp.json();
    const modeText = cfg.defaultWorkers <= 1 ? "顺序扫描" : `并发 ${cfg.defaultWorkers}`;
    el.envBadge.textContent = `${cfg.os} · ${modeText}`;
    el.exitBtn.hidden = !cfg.canShutdown;
    if (typeof cfg.totalSavedEpisodes === "number") {
      el.savedCountBadge.textContent = String(cfg.totalSavedEpisodes);
    }
    if (typeof cfg.uploadActiveCount === "number") {
      state.uploadActiveCount = cfg.uploadActiveCount;
    }
    if (typeof cfg.netdiskActiveCount === "number") {
      state.netdiskActiveCount = cfg.netdiskActiveCount;
      if (el.netdiskActiveBadge) {
        el.netdiskActiveBadge.textContent = String(cfg.netdiskActiveCount);
        el.netdiskActiveBadge.hidden = cfg.netdiskActiveCount <= 0;
      }
    }
    if (cfg.dbPath) {
      el.dbPathNote.textContent = `SQLite: ${cfg.dbPath}`;
      el.dbPathNote.title = cfg.dbPath;
    }
    if (cfg.defaultRoot) {
      state.paths = splitPaths(cfg.defaultRoot);
      shouldRunDefaultScan = state.paths.length > 0;
    }
  } catch (_) {
    el.envBadge.textContent = "已连接";
  }

  // 无论配置接口是否成功，都渲染路径区域的初始状态。
  renderPathTags();
  if (shouldRunDefaultScan) {
    await runScan();
  }
}

function bindEvents() {
  directoryBrowser.bindEvents();
  el.exitBtn.addEventListener("click", async () => {
    if (el.scanBtn.disabled) {
      showNotice("当前仍在扫描，请等待扫描完成后再安全退出。");
      return;
    }
    const cfg = await fetch("/api/config", { cache: "no-store" }).then((r) => r.json()).catch(() => null);
    const activeUploads = (cfg?.uploadActiveCount ?? state.uploadActiveCount ?? 0)
      + (cfg?.netdiskActiveCount ?? state.netdiskActiveCount ?? 0);
    if (activeUploads > 0) {
      el.shutdownUploadWarn.textContent = `当前仍有 ${activeUploads} 项上传/网盘任务正在进行，安全退出将暂停传输并保存断点，下次启动可自动续传。`;
      el.shutdownUploadWarn.hidden = false;
    } else {
      el.shutdownUploadWarn.hidden = true;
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

  el.scanDatesList.addEventListener("click", (evt) => {
    const chip = evt.target.closest("[data-scan-date]");
    if (!chip) return;
    const dateKey = chip.dataset.scanDate || "";
    state.selectedDate = state.selectedDate === dateKey ? "" : dateKey;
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
  el.pathTags.addEventListener("click", async (evt) => {
    const ejectAllBtn = evt.target.closest("[data-eject-all-scan-paths]");
    if (ejectAllBtn) {
      if (!state.paths.length) return;
      await handleEjectScanPaths(state.paths.slice(), ejectAllBtn);
      return;
    }
    const ejectBtn = evt.target.closest("[data-eject-scan-path]");
    if (ejectBtn) {
      const targetPath = ejectBtn.dataset.ejectScanPath || "";
      if (!targetPath) return;
      await handleEjectScanPaths([targetPath], ejectBtn);
      return;
    }
    const removeBtn = evt.target.closest("[data-remove-path]");
    if (!removeBtn) return;
    state.paths.splice(Number(removeBtn.dataset.removePath), 1);
    renderPathTags();
  });

  el.browseBtn.addEventListener("click", async () => {
    state.dirBrowsePurpose = "scan";
    el.dirConfirmBtn.textContent = "选择当前目录并添加";
    el.dirDialog.showModal();
    await loadDirectory("", true, {
      autoSelectDetected: true,
      existingPaths: state.paths,
      multiSelect: true,
      confirmLabel: "选择当前目录并添加"
    });
  });

  el.dirDialog.addEventListener("close", () => {
    directoryBrowser.cancel();
    el.dirDialog.returnValue = "";
  });

  el.dirRootsBtn.addEventListener("click", () => loadDirectory("", false, { clearSelectedDetected: true }));
  el.dirUpBtn.addEventListener("click", () => loadDirectory(state.dirBrowseParent, false, { clearSelectedDetected: true }));
  el.dirRedetectBtn?.addEventListener("click", () => directoryBrowser.redetect());

  el.dirConfirmBtn.addEventListener("click", async () => {
    const pickedList = directoryBrowser.getSelectedPaths();
    if (!pickedList.length) return;
    el.dirDialog.close("confirm");
    if (state.dirBrowsePurpose === "stats_ingest") {
      const stats = await ensureStatsController();
      await stats.runDirectIngest(pickedList[0]);
      return;
    }
    if (state.dirBrowsePurpose === "upload_root") {
      const upload = await ensureUploadController();
      if (typeof upload.openRoots === "function") {
        await upload.openRoots(pickedList);
      } else {
        await upload.openRoot(pickedList[0]);
      }
      return;
    }
    for (const p of pickedList) {
      addPath(p);
    }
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
    videoController.cancel();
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

function getPathDiskKey(rawPath) {
  const trimmed = String(rawPath || "").trim();
  if (/^[a-zA-Z]:/.test(trimmed)) {
    return `${trimmed[0].toUpperCase()}:`;
  }
  const slash = trimmed.replace(/\\/g, "/").replace(/\/+$/, "");
  const parts = slash.split("/").filter(Boolean);
  if (parts.length >= 3 && (parts[0] === "media" || parts[0] === "run")) {
    return `/${parts.slice(0, 3).join("/")}`;
  }
  if (parts.length >= 2 && (parts[0] === "mnt" || parts[0] === "Volumes")) {
    return `/${parts.slice(0, 2).join("/")}`;
  }
  return slash.toLowerCase();
}

function removeScanPathsForEjectedDisks(targetPaths = [], diskLabels = []) {
  if (!state.paths.length) return;
  const ejectedKeys = new Set();
  for (const p of targetPaths) {
    const k = getPathDiskKey(p);
    if (k) ejectedKeys.add(k);
  }
  const labelSet = new Set(diskLabels.map((s) => String(s || "").trim().toUpperCase()).filter(Boolean));
  const next = state.paths.filter((p) => {
    const key = getPathDiskKey(p);
    if (ejectedKeys.has(key)) return false;
    if (/^[a-zA-Z]:/.test(p) && labelSet.has(`${p[0].toUpperCase()}:`)) return false;
    return true;
  });
  if (next.length !== state.paths.length) {
    state.paths = next;
    renderPathTags();
  }
}

async function handleEjectScanPaths(targetPaths, triggerBtn) {
  if (!targetPaths.length) return;
  if (el.scanBtn?.disabled) {
    showNotice("当前正在扫描统计，请等待扫描完成后再安全退出磁盘。");
    return;
  }
  const activeUploads = state.uploadActiveCount || 0;
  if (activeUploads > 0 && !window.confirm(`当前仍有 ${activeUploads} 条数据正在上传，安全退出磁盘将先停止该盘任务并保留断点，随后卸载磁盘，是否继续？`)) {
    return;
  }
  showError("");
  const prevText = triggerBtn ? triggerBtn.textContent : "";
  if (triggerBtn) {
    triggerBtn.disabled = true;
    triggerBtn.textContent = "卸载中...";
  }
  try {
    const resp = await fetch("/api/fs/eject", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(targetPaths.length === 1 ? { path: targetPaths[0] } : { paths: targetPaths })
    });
    const data = await resp.json().catch(() => ({}));
    if (!resp.ok) {
      throw new Error(data.error || "安全退出磁盘失败");
    }
    removeScanPathsForEjectedDisks(targetPaths, Array.isArray(data.ejectedDisks) ? data.ejectedDisks : []);
    showNotice(data.message || "磁盘已安全卸载，可放心拔出");
  } catch (err) {
    showError(err.message || "安全退出磁盘失败");
  } finally {
    if (triggerBtn && triggerBtn.isConnected) {
      triggerBtn.disabled = false;
      triggerBtn.textContent = prevText;
    }
  }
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
    const eject = document.createElement("button");
    eject.type = "button";
    eject.className = "path-tag-eject";
    eject.dataset.ejectScanPath = path;
    eject.title = `安全卸载目录所在磁盘（${path}）`;
    eject.setAttribute("aria-label", `安全退出磁盘 ${path}`);
    eject.textContent = "安全退出";
    const remove = document.createElement("button");
    remove.type = "button";
    remove.className = "path-tag-remove";
    remove.dataset.removePath = String(index);
    remove.title = `仅从列表移除目录 ${path}（不卸载磁盘）`;
    remove.setAttribute("aria-label", `删除目录 ${path}`);
    remove.textContent = "×";
    tag.append(label, eject, remove);
    el.pathTags.appendChild(tag);
  });
  if (state.paths.length > 1) {
    const ejectAll = document.createElement("button");
    ejectAll.type = "button";
    ejectAll.className = "path-tags-eject-all";
    ejectAll.dataset.ejectAllScanPaths = "1";
    ejectAll.title = "一键安全卸载所有已选目录对应的磁盘";
    ejectAll.textContent = "一键退出全部";
    el.pathTags.appendChild(ejectAll);
  }
}

function renderScanProgress(prog) {
  if (!el.scanProgressWrap) return;
  if (!prog) {
    el.scanProgressWrap.hidden = true;
    return;
  }
  el.scanProgressWrap.hidden = false;
  const targetPart = prog.targetTotal > 1 && prog.targetIndex > 0
    ? `（目录 ${prog.targetIndex}/${prog.targetTotal}）`
    : "";
  const elapsedSec = prog.elapsedMs > 0 ? `${(prog.elapsedMs / 1000).toFixed(1)}s` : "";
  const cachePart = prog.cacheHits > 0 ? `缓存命中 ${prog.cacheHits}` : "";

  if (prog.phase === "saving") {
    el.scanProgressLabel.textContent = `正在同步写入 SQLite 数据库…`;
    const totalDone = prog.doneBefore || 0;
    el.scanProgressStats.textContent = [
      totalDone > 0 ? `共 ${totalDone} 条` : "",
      cachePart,
      elapsedSec
    ].filter(Boolean).join(" · ");
    el.scanProgressBar?.removeAttribute("value");
    el.scanProgressDetail.textContent = prog.currentTarget || "正在写入扫描结果与质检状态";
    el.scanBtn.textContent = "入库中...";
    return;
  }

  if (prog.phase === "scanning" && prog.total > 0) {
    const ratio = Math.max(0, Math.min(1, (prog.scanned || 0) / prog.total));
    const pct = (ratio * 100).toFixed(1);
    el.scanProgressLabel.textContent = `正在扫描 MCAP 时长与质检状态${targetPart}`;
    const doneTotal = (prog.doneBefore || 0) + (prog.scanned || 0);
    el.scanProgressStats.textContent = [
      `${pct}%`,
      `${prog.scanned || 0} / ${prog.total} 条`,
      prog.doneBefore > 0 ? `累计 ${doneTotal} 条` : "",
      cachePart,
      elapsedSec
    ].filter(Boolean).join(" · ");
    if (el.scanProgressBar) el.scanProgressBar.value = ratio;
    const itemPart = [prog.currentGroup, prog.currentItem].filter(Boolean).join(" / ");
    el.scanProgressDetail.textContent = itemPart
      ? `${prog.currentTarget ? `${prog.currentTarget} · ` : ""}${itemPart}`
      : (prog.currentTarget || "正在读取目录…");
    el.scanBtn.textContent = `扫描中 ${Math.round(ratio * 100)}%`;
    return;
  }

  el.scanProgressLabel.textContent = `正在发现数据目录${targetPart}…`;
  el.scanProgressStats.textContent = [
    prog.doneBefore > 0 ? `前序已完成 ${prog.doneBefore} 条` : "",
    elapsedSec
  ].filter(Boolean).join(" · ");
  el.scanProgressBar?.removeAttribute("value");
  el.scanProgressDetail.textContent = prog.currentTarget || "正在遍历任务与数据子目录";
  el.scanBtn.textContent = "扫描中...";
}

async function runScan() {
  const path = state.paths.join(";");
  if (!state.paths.length) {
    showError("请先点击「选择目录」添加至少一个目录路径。");
    return;
  }

  const scanId = `scan_${Date.now()}_${Math.random().toString(36).slice(2, 8)}`;
  let pollStopped = false;
  let pollTimer = null;

  showError("");
  showNotice("");
  renderScanScheduleWarnings(0, []);
  el.scanBtn.disabled = true;
  el.scanBtn.textContent = "扫描中...";
  el.browseBtn.disabled = true;
  renderScanProgress({ phase: "discovering", targetIndex: 0, targetTotal: 0 });

  const pollProgress = async () => {
    if (pollStopped) return;
    try {
      const r = await fetch(`/api/scan/progress?id=${encodeURIComponent(scanId)}`, { cache: "no-store" });
      if (!r.ok || pollStopped) return;
      const p = await r.json();
      if (!pollStopped && p && p.active) {
        renderScanProgress(p);
      }
    } catch (_) {
      // 忽略瞬时轮询异常
    }
  };
  pollTimer = setInterval(() => {
    void pollProgress();
  }, 200);

  try {
    const resp = await fetch("/api/scan", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        path,
        scanId,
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
    pollStopped = true;
    if (pollTimer) {
      clearInterval(pollTimer);
      pollTimer = null;
    }
    renderScanProgress(null);
    el.scanBtn.disabled = false;
    el.scanBtn.textContent = "开始统计";
    el.browseBtn.disabled = false;
  }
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
  el.shutdownConfirmBtn.textContent = "正在退出守护进程与服务…";
  el.shutdownError.hidden = true;
  el.shutdownError.textContent = "";

  // 先释放正在播放的视频请求并断开上传页与网盘页 SSE 长连接，避免退出时阻塞服务关闭。
  if (el.videoDialog.open) {
    el.videoDialog.close();
  } else {
    videoController.cancel();
  }
  uploadController?.closeQcDialog?.();
  uploadController?.closeEvents?.();
  netdiskController?.closeEvents?.();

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
    try {
      window.opener = null;
      window.open("", "_self");
      window.close();
    } catch (_) {
      // 浏览器拦截非脚本打开的标签页关闭时，保留已退出的遮罩提示
    }
  } catch (err) {
    state.shutdownInProgress = false;
    el.shutdownConfirmBtn.disabled = false;
    el.shutdownConfirmBtn.textContent = "安全退出";
    el.shutdownError.textContent = err.message || "安全退出失败，请检查本机服务状态。";
    el.shutdownError.hidden = false;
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
    if (typeof cfg.uploadActiveCount === "number") {
      state.uploadActiveCount = cfg.uploadActiveCount;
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

// 首次进入数据上传页签时才下载并初始化上传模块。
async function ensureUploadController() {
  if (!uploadControllerPromise) {
    uploadControllerPromise = import("./js/upload.js")
      .then(async ({ createUploadController }) => {
        uploadController = createUploadController({
          state,
          el,
          loadDirectory,
          formatHMS,
          formatBytes,
          QC_LABELS,
          playFileLeftEye: videoController.playFileLeftEye,
          openNetdiskSettings: async (pane = "transfer") => {
            const nd = await ensureNetdiskController();
            await nd.openSettings(pane);
          },
          onNetdiskHandoff: async (payload) => {
            await switchTab("netdisk");
            const nd = await ensureNetdiskController();
            nd.switchSubView(payload?.targetView || "progress", payload?.message || "");
          }
        });
        await uploadController.init();
        return uploadController;
      })
      .catch((err) => {
        uploadControllerPromise = null;
        throw err;
      });
  }
  return uploadControllerPromise;
}

// 首次进入网盘上传页签时才下载并初始化网盘模块。
async function ensureNetdiskController() {
  if (!netdiskControllerPromise) {
    netdiskControllerPromise = import("./js/netdisk.js")
      .then(async ({ createNetdiskController }) => {
        netdiskController = createNetdiskController({
          state,
          el,
          formatBytes,
          getScanPaths: () => state.paths.slice(),
          onConfigSynced: (cfg) => {
            uploadController?.syncNetdiskAutoUploadUI?.(cfg);
          },
          onRequestShutdown: () => {
            if (el.exitBtn && !el.exitBtn.hidden) {
              el.exitBtn.click();
            } else {
              void requestSafeShutdown();
            }
          }
        });
        await netdiskController.init();
        return netdiskController;
      })
      .catch((err) => {
        netdiskControllerPromise = null;
        throw err;
      });
  }
  return netdiskControllerPromise;
}

function bindTabEvents() {
  const tabBtns = [el.tabScanBtn, el.tabStatsBtn, el.tabUploadBtn, el.tabNetdiskBtn].filter(Boolean);
  el.tabScanBtn.addEventListener("click", () => switchTab("scan"));
  el.tabStatsBtn.addEventListener("click", () => switchTab("stats"));
  el.tabUploadBtn.addEventListener("click", () => switchTab("upload"));
  el.tabNetdiskBtn?.addEventListener("click", () => switchTab("netdisk"));
  tabBtns.forEach((tabBtn, index) => {
    tabBtn.addEventListener("keydown", (evt) => {
      if (evt.key === "ArrowRight" || evt.key === "ArrowLeft") {
        evt.preventDefault();
        const delta = evt.key === "ArrowRight" ? 1 : -1;
        const next = tabBtns[(index + delta + tabBtns.length) % tabBtns.length];
        next.focus();
      }
    });
  });
}

async function switchTab(tab) {
  state.activeTab = tab;
  el.tabScanBtn.setAttribute("aria-selected", String(tab === "scan"));
  el.tabStatsBtn.setAttribute("aria-selected", String(tab === "stats"));
  el.tabUploadBtn.setAttribute("aria-selected", String(tab === "upload"));
  el.tabNetdiskBtn?.setAttribute("aria-selected", String(tab === "netdisk"));
  el.scanPanel.hidden = tab !== "scan";
  el.statsPanel.hidden = tab !== "stats";
  el.uploadPanel.hidden = tab !== "upload";
  if (el.netdiskPanel) el.netdiskPanel.hidden = tab !== "netdisk";
  if (tab === "stats") {
    try {
      const stats = await ensureStatsController();
      stats.onTabActivated();
    } catch (err) {
      el.statsErrorBanner.textContent = err.message || "加载统计模块失败";
      el.statsErrorBanner.hidden = false;
    }
  } else {
    statsController?.onTabDeactivated?.();
    if (tab === "upload") {
      try {
        await ensureUploadController();
      } catch (err) {
        el.uploadErrorBanner.textContent = err.message || "加载上传模块失败";
        el.uploadErrorBanner.hidden = false;
      }
    } else if (tab === "netdisk") {
      try {
        await ensureNetdiskController();
      } catch (err) {
        if (el.ndErrorBanner) {
          el.ndErrorBanner.textContent = err.message || "加载网盘上传模块失败";
          el.ndErrorBanner.hidden = false;
        }
      }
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

