/**
 * 「数据上传」多条数据同时手动质检工作台控制器。
 * 支持同时播放 2/3/4 条独立数据的左眼视频与倍速切换，整批检完后自动切入下一批。
 */

import { createQCPrefetcher } from "./qc-prefetch.js";

const STORAGE_SLOTS_KEY = "mcap-time:qc-slots";
const STORAGE_RATE_KEY = "mcap-time:qc-rate";
const VALID_SLOTS = [2, 3, 4];
const VALID_RATES = [1, 1.5, 2, 3, 4, 6, 8];
const BATCH_ENTER_COOLDOWN_MS = 500;
const RE_EPISODE_TS = /^(\d{4})(\d{2})(\d{2})_(\d{2})(\d{2})(\d{2})(?:_(\d{3}))?(?:$|_)/;

function extractTaskName(ep) {
  const id = String(ep?.id || "");
  const slash = id.indexOf("/");
  return slash > 0 ? id.slice(0, slash) : "";
}

function extractFolderTimestampKey(ep) {
  const id = String(ep?.id || "");
  const folder = id.includes("/") ? id.slice(id.lastIndexOf("/") + 1) : id;
  const m = RE_EPISODE_TS.exec(folder);
  if (!m) return "";
  return `${m[1]}${m[2]}${m[3]}${m[4]}${m[5]}${m[6]}${m[7] || "000"}`;
}

function compareEpisodesByTimeAsc(a, b) {
  const ta = extractFolderTimestampKey(a);
  const tb = extractFolderTimestampKey(b);
  if (ta && tb && ta !== tb) return ta < tb ? -1 : 1;
  if (ta && !tb) return -1;
  if (!ta && tb) return 1;
  return String(a?.id || "").localeCompare(String(b?.id || ""));
}

function joinFilePath(dir, fileName) {
  const cleanDir = String(dir || "").replace(/[\\/]+$/, "");
  const sep = cleanDir.includes("\\") ? "\\" : "/";
  return `${cleanDir}${sep}${fileName}`;
}

function readStoredNumber(key, validList, fallback) {
  try {
    const raw = Number(localStorage.getItem(key));
    if (validList.includes(raw)) return raw;
  } catch (_) {
    // 忽略隐私模式存储限制
  }
  return fallback;
}

function writeStoredNumber(key, value) {
  try {
    localStorage.setItem(key, String(value));
  } catch (_) {
    // 忽略存储限制
  }
}

export function createUploadQCController({
  el,
  apiJSON,
  formatSecHMS,
  QC_LABELS,
  getEpisodes,
  isEpisodeReserved,
  onPatchUpdated,
  onStateUpdated,
  onDialogClosed
}) {
  let bound = false;
  let slotCount = readStoredNumber(STORAGE_SLOTS_KEY, VALID_SLOTS, 2);
  let playbackRate = readStoredNumber(STORAGE_RATE_KEY, VALID_RATES, 2);
  let scopeMode = "pending"; // pending | unuploaded
  let taskFilter = "";
  let allPaused = false;
  let focusedSlotIndex = -1;
  let focusedRate = 1;
  let batchPassing = false;
  let undoing = false;
  let prefetchActive = false;
  let sessionEpoch = 0;
  let batchLoadedAt = 0;
  let slots = [];
  let queue = [];
  let activeIds = new Set();
  let skippedIds = new Set();
  let undoStack = [];
  let sessionStats = { pass: 0, fail: 0 };
  let activeProbes = 0;
  const maxConcurrentProbes = 4; // SSD 场景放开 4 路并行探测，命中预热缓存时零磁盘读取
  const probeWaiters = [];
  const prefetcher = createQCPrefetcher();
  let noticeTimer = null;

  function acquireProbeSlot() {
    if (activeProbes < maxConcurrentProbes) {
      activeProbes++;
      return Promise.resolve();
    }
    return new Promise((resolve) => {
      probeWaiters.push(resolve);
    });
  }

  function releaseProbeSlot() {
    activeProbes = Math.max(0, activeProbes - 1);
    const next = probeWaiters.shift();
    if (next) {
      activeProbes++;
      next();
    }
  }

  function showError(msg) {
    if (!el.uploadQcError) return;
    el.uploadQcError.textContent = msg || "";
    el.uploadQcError.hidden = !msg;
  }

  function showNotice(msg) {
    if (!el.uploadQcNotice) return;
    if (noticeTimer) {
      clearTimeout(noticeTimer);
      noticeTimer = null;
    }
    el.uploadQcNotice.textContent = msg || "";
    el.uploadQcNotice.hidden = !msg;
    if (msg) {
      noticeTimer = setTimeout(() => {
        el.uploadQcNotice.hidden = true;
      }, 3200);
    }
  }

  function syncTaskFilterOptions(episodes) {
    if (!el.uploadQcTaskSelect) return;
    const taskCounts = new Map();
    for (const ep of episodes || []) {
      if (!ep || ep.uploaded || ep.error || !ep.fileName) continue;
      if (isEpisodeReserved?.(ep.id)) continue;
      if (scopeMode === "pending" && ep.status !== "pending") continue;
      const task = extractTaskName(ep);
      if (task) taskCounts.set(task, (taskCounts.get(task) || 0) + 1);
    }
    const tasks = Array.from(taskCounts.keys()).sort((a, b) => a.localeCompare(b));
    if (tasks.length <= 1) {
      taskFilter = "";
      el.uploadQcTaskSelect.hidden = true;
      el.uploadQcTaskSelect.value = "";
      return;
    }
    if (taskFilter && !taskCounts.has(taskFilter)) {
      taskFilter = "";
    }
    const frag = document.createDocumentFragment();
    const allOpt = document.createElement("option");
    allOpt.value = "";
    allOpt.textContent = `全部任务 (${tasks.length})`;
    frag.appendChild(allOpt);
    for (const task of tasks) {
      const opt = document.createElement("option");
      opt.value = task;
      opt.textContent = `${task} (${taskCounts.get(task)})`;
      frag.appendChild(opt);
    }
    el.uploadQcTaskSelect.replaceChildren(frag);
    el.uploadQcTaskSelect.value = taskFilter;
    el.uploadQcTaskSelect.hidden = false;
  }

  function filterCandidates(episodes) {
    return (episodes || [])
      .filter((ep) => {
        if (!ep || ep.uploaded || ep.error || !ep.fileName) return false;
        if (isEpisodeReserved?.(ep.id)) return false;
        if (taskFilter && extractTaskName(ep) !== taskFilter) return false;
        if (scopeMode === "pending") {
          return ep.status === "pending";
        }
        return true;
      })
      .sort(compareEpisodesByTimeAsc);
  }

  function releaseSlotMedia(slot) {
    if (!slot) return;
    slot.token++;
    slot.probeController?.abort();
    slot.probeController = null;
    slot.mediaReady = false;
    slot.loopCompleted = false;
    slot.lastVideoTime = 0;
    slot.codecLabel = "";
    slot.card?.classList.remove("is-looped");
    if (slot.videoEl) {
      slot.videoEl.onloadeddata = null;
      slot.videoEl.onplaying = null;
      slot.videoEl.ontimeupdate = null;
      slot.videoEl.onerror = null;
      slot.videoEl.pause();
      slot.videoEl.removeAttribute("src");
      slot.videoEl.load();
      slot.videoEl.hidden = true;
    }
    if (slot.imgEl) {
      slot.imgEl.onload = null;
      slot.imgEl.onerror = null;
      slot.imgEl.removeAttribute("src");
      slot.imgEl.hidden = true;
    }
  }

  function effectiveRateForSlot(slot) {
    return focusedSlotIndex === slot.index ? focusedRate : playbackRate;
  }

  function formatPlayingStatus(slot, rateOverride = null) {
    const rateNow = rateOverride ?? effectiveRateForSlot(slot);
    const base = `左眼 · ${slot.codecLabel || "MP4"} · ${rateNow}x`;
    return slot.loopCompleted ? `${base} · 已看1轮` : base;
  }

  function syncSlotRateLabel(slot, rate) {
    if (!slot?.statusBar) return;
    if (/^左眼 · /.test(slot.statusBar.textContent)) {
      slot.statusBar.textContent = formatPlayingStatus(slot, rate);
    }
  }

  function exitFocusSlot({ resumeOthers = true } = {}) {
    if (focusedSlotIndex < 0) return;
    focusedSlotIndex = -1;
    focusedRate = 1;
    el.uploadQcGrid?.classList.remove("is-focus-mode");
    for (const slot of slots) {
      slot.card?.classList.remove("is-focused");
      if (slot.videoEl && !slot.videoEl.hidden && !slot.decision) {
        slot.videoEl.defaultPlaybackRate = playbackRate;
        slot.videoEl.playbackRate = playbackRate;
        syncSlotRateLabel(slot, playbackRate);
        if (resumeOthers && !allPaused) {
          slot.videoEl.play().catch(() => {});
        }
      }
    }
    updateToolbarUI();
  }

  function toggleFocusSlot(index) {
    const target = slots[index];
    if (!target || !target.episode || target.decision) return;
    if (focusedSlotIndex === index) {
      exitFocusSlot({ resumeOthers: true });
      return;
    }
    focusedSlotIndex = index;
    focusedRate = 1;
    el.uploadQcGrid?.classList.add("is-focus-mode");
    for (const slot of slots) {
      const isTarget = slot.index === index;
      slot.card?.classList.toggle("is-focused", isTarget);
      if (!slot.videoEl || slot.videoEl.hidden) continue;
      if (isTarget) {
        slot.videoEl.defaultPlaybackRate = focusedRate;
        slot.videoEl.playbackRate = focusedRate;
        syncSlotRateLabel(slot, focusedRate);
        if (!allPaused) {
          slot.videoEl.play().catch(() => {});
        }
      } else {
        slot.videoEl.pause();
      }
    }
    updateToolbarUI();
  }

  function cancelPrefetchOnce({ beacon = false } = {}) {
    if (!prefetchActive) return;
    prefetchActive = false;
    prefetcher.cancel({ beacon });
  }

  function destroyAllSlots({ beacon = false } = {}) {
    sessionEpoch++;
    exitFocusSlot({ resumeOthers: false });
    cancelPrefetchOnce({ beacon });
    for (const slot of slots) {
      releaseSlotMedia(slot);
    }
    slots = [];
    activeIds.clear();
    el.uploadQcGrid?.replaceChildren();
  }

  function updateToolbarUI() {
    if (el.uploadQcSlotGroup) {
      for (const btn of el.uploadQcSlotGroup.querySelectorAll("[data-qc-slots]")) {
        const active = Number(btn.dataset.qcSlots) === slotCount;
        btn.classList.toggle("is-active", active);
        btn.setAttribute("aria-pressed", String(active));
      }
    }
    if (el.uploadQcSpeedGroup) {
      const activeRate = focusedSlotIndex >= 0 ? focusedRate : playbackRate;
      for (const btn of el.uploadQcSpeedGroup.querySelectorAll("[data-qc-rate]")) {
        const active = Number(btn.dataset.qcRate) === activeRate;
        btn.classList.toggle("is-active", active);
        btn.setAttribute("aria-pressed", String(active));
      }
    }
    if (el.uploadQcScopeSelect) {
      el.uploadQcScopeSelect.value = scopeMode;
    }
    if (el.uploadQcTaskSelect && !el.uploadQcTaskSelect.hidden) {
      el.uploadQcTaskSelect.value = taskFilter;
    }
    const activeRemaining = slots.filter((s) => s.episode && !s.decision).length;
    const readyRemaining = slots.filter((s) => s.episode && !s.decision && !s.busy && s.mediaReady).length;
    if (el.uploadQcPassRestBtn) {
      el.uploadQcPassRestBtn.disabled = batchPassing || undoing || readyRemaining === 0;
      el.uploadQcPassRestBtn.textContent = readyRemaining > 0
        ? `其余全合格 (${readyRemaining})`
        : "其余全合格";
    }
    if (el.uploadQcTogglePlayBtn) {
      el.uploadQcTogglePlayBtn.textContent = allPaused ? "全部播放" : "全部暂停";
    }
    if (el.uploadQcUndoBtn) {
      el.uploadQcUndoBtn.disabled = undoing || batchPassing || undoStack.length === 0;
      el.uploadQcUndoBtn.textContent = undoStack.length > 0
        ? `撤销上一条 (${undoStack.length})`
        : "撤销上一条";
    }
    if (el.uploadQcStats) {
      const done = sessionStats.pass + sessionStats.fail;
      const remain = queue.length + activeRemaining;
      el.uploadQcStats.textContent = `已检 ${done}（合格 ${sessionStats.pass} / 不合格 ${sessionStats.fail}）· 本批待判 ${activeRemaining} · 剩余 ${remain}`;
    }
    if (el.uploadQcGrid) {
      el.uploadQcGrid.dataset.slots = String(slotCount);
    }
  }

  function applyPlaybackRateToAll() {
    for (const slot of slots) {
      if (slot.videoEl && !slot.videoEl.hidden) {
        slot.videoEl.defaultPlaybackRate = playbackRate;
        slot.videoEl.playbackRate = playbackRate;
      }
    }
  }

  function popNextEpisode() {
    const latestMap = new Map((getEpisodes() || []).map((ep) => [ep.id, ep]));
    while (queue.length > 0) {
      const candidateId = queue.shift();
      if (activeIds.has(candidateId) || skippedIds.has(candidateId)) continue;
      const ep = latestMap.get(candidateId);
      if (!ep || ep.uploaded || ep.error || !ep.fileName) continue;
      if (isEpisodeReserved?.(ep.id)) continue;
      if (taskFilter && extractTaskName(ep) !== taskFilter) continue;
      if (scopeMode === "pending" && ep.status !== "pending") continue;
      return ep;
    }
    return null;
  }

  function createSlotCard(index) {
    const card = document.createElement("article");
    card.className = "qc-card";
    card.dataset.slotIndex = String(index);

    const head = document.createElement("div");
    head.className = "qc-card-head";

    const titleWrap = document.createElement("div");
    titleWrap.className = "qc-card-title-wrap";

    const indexTag = document.createElement("span");
    indexTag.className = "qc-slot-index mono";
    indexTag.textContent = `#${index + 1}`;

    const idEl = document.createElement("span");
    idEl.className = "qc-card-id mono";
    idEl.textContent = "等待分配…";

    titleWrap.append(indexTag, idEl);

    const metaWrap = document.createElement("div");
    metaWrap.className = "qc-card-meta";

    const durEl = document.createElement("span");
    durEl.className = "qc-card-dur mono tabular";
    durEl.textContent = "--:--";

    const badgeEl = document.createElement("span");
    badgeEl.className = "badge badge-warn";
    badgeEl.textContent = "待检";

    metaWrap.append(durEl, badgeEl);
    head.append(titleWrap, metaWrap);

    const stage = document.createElement("div");
    stage.className = "qc-stage";

    const videoEl = document.createElement("video");
    videoEl.className = "qc-video";
    videoEl.controls = true;
    videoEl.muted = true;
    videoEl.loop = true;
    videoEl.playsInline = true;
    videoEl.hidden = true;

    const imgEl = document.createElement("img");
    imgEl.className = "qc-image";
    imgEl.alt = "左眼质检画面";
    imgEl.hidden = true;

    const placeholderEl = document.createElement("div");
    placeholderEl.className = "qc-placeholder";
    placeholderEl.textContent = "暂无更多待质检数据";

    stage.append(videoEl, imgEl, placeholderEl);

    const statusBar = document.createElement("div");
    statusBar.className = "qc-card-status mono";
    statusBar.textContent = "空闲";

    const actions = document.createElement("div");
    actions.className = "qc-card-actions";

    const passBtn = document.createElement("button");
    passBtn.type = "button";
    passBtn.className = "btn qc-btn-pass";
    passBtn.dataset.qcAction = "pass";
    passBtn.dataset.slotIndex = String(index);
    passBtn.textContent = "合格";
    passBtn.disabled = true;

    const failBtn = document.createElement("button");
    failBtn.type = "button";
    failBtn.className = "btn qc-btn-fail";
    failBtn.dataset.qcAction = "fail";
    failBtn.dataset.slotIndex = String(index);
    failBtn.textContent = "不合格";
    failBtn.disabled = true;

    const skipBtn = document.createElement("button");
    skipBtn.type = "button";
    skipBtn.className = "btn btn-secondary btn-sm qc-btn-skip";
    skipBtn.dataset.qcAction = "skip";
    skipBtn.dataset.slotIndex = String(index);
    skipBtn.textContent = "跳过";
    skipBtn.disabled = true;

    actions.append(passBtn, failBtn, skipBtn);
    card.append(head, stage, statusBar, actions);

    return {
      index,
      token: 0,
      busy: false,
      decision: "",
      episode: null,
      startedAt: "",
      probeController: null,
      mediaReady: false,
      loopCompleted: false,
      lastVideoTime: 0,
      codecLabel: "",
      card,
      idEl,
      durEl,
      badgeEl,
      videoEl,
      imgEl,
      placeholderEl,
      statusBar,
      passBtn,
      failBtn,
      skipBtn
    };
  }

  function setSlotButtonsDisabled(slot, disabled) {
    slot.passBtn.disabled = disabled;
    slot.failBtn.disabled = disabled;
    slot.skipBtn.disabled = disabled;
  }

  async function loadEpisodeIntoSlot(slot, ep) {
    if (slot.episode) {
      activeIds.delete(slot.episode.id);
    }
    releaseSlotMedia(slot);
    slot.episode = ep;
    slot.busy = false;
    slot.decision = "";
    slot.startedAt = ep ? new Date().toISOString() : "";
    slot.card.classList.remove("is-decided", "is-decided-pass", "is-decided-fail", "is-decided-skip");

    if (!ep) {
      slot.card.classList.add("is-empty");
      slot.idEl.textContent = "已完成";
      slot.idEl.title = "";
      slot.durEl.textContent = "--:--";
      slot.badgeEl.className = "badge";
      slot.badgeEl.textContent = "空闲";
      slot.placeholderEl.textContent = "当前目录中没有其他待质检数据。";
      slot.placeholderEl.hidden = false;
      slot.statusBar.textContent = "空闲";
      setSlotButtonsDisabled(slot, true);
      updateToolbarUI();
      return;
    }

    activeIds.add(ep.id);
    slot.card.classList.remove("is-empty");
    slot.idEl.textContent = ep.id;
    slot.idEl.title = `${ep.id}\n${ep.directory}`;
    slot.durEl.textContent = formatSecHMS(ep.durationSeconds);
    slot.badgeEl.className = `badge ${ep.status === "pass" ? "badge-ok" : ep.status === "fail" ? "badge-err" : "badge-warn"}`;
    slot.badgeEl.textContent = QC_LABELS[ep.status] || ep.status;
    slot.placeholderEl.textContent = "正在探测左眼视频…";
    slot.placeholderEl.hidden = false;
    slot.statusBar.textContent = "正在探测左眼 Topic…";
    setSlotButtonsDisabled(slot, false);
    updateToolbarUI();

    const token = ++slot.token;
    const filePath = joinFilePath(ep.directory, ep.fileName);
    const controller = new AbortController();
    slot.probeController = controller;

    await acquireProbeSlot();
    let released = false;
    const releaseOnce = () => {
      if (!released) {
        released = true;
        releaseProbeSlot();
      }
    };

    try {
      if (token !== slot.token || !el.uploadQcDialog?.open) {
        releaseOnce();
        return;
      }
      const probeQuery = `file=${encodeURIComponent(filePath)}&topic=auto`;
      const resp = await fetch(`/api/video/probe?${probeQuery}`, {
        signal: controller.signal
      });
      const data = await resp.json().catch(() => ({}));
      releaseOnce();
      if (token !== slot.token || !el.uploadQcDialog?.open) return;
      if (!resp.ok) {
        slot.placeholderEl.textContent = data.error || `视频探测失败 (${resp.status})`;
        slot.placeholderEl.hidden = false;
        slot.statusBar.textContent = data.error || `探测失败 (${resp.status})`;
        return;
      }

      const resolvedTopic = data.topic || "auto";
      const playBaseQuery = `file=${encodeURIComponent(filePath)}&topic=${encodeURIComponent(resolvedTopic)}`;

      if (data.mode === "mp4") {
        const canPlayH265 = Boolean(
          slot.videoEl.canPlayType('video/mp4; codecs="hvc1.1.6.L93.B0"') ||
          slot.videoEl.canPlayType('video/mp4; codecs="hev1.1.6.L93.B0"')
        );
        let useTranscode = data.codec === "h265" && !canPlayH265 && Boolean(data.ffmpegAvailable);
        let retriedTranscode = useTranscode;

        const startMP4 = () => {
          if (token !== slot.token) return;
          const playUrl = useTranscode
            ? `/api/video/play?${playBaseQuery}&transcode=h264`
            : `/api/video/play?${playBaseQuery}`;
          slot.imgEl.hidden = true;
          slot.placeholderEl.hidden = true;
          slot.videoEl.hidden = false;
          const targetRate = effectiveRateForSlot(slot);
          slot.videoEl.defaultPlaybackRate = targetRate;
          slot.videoEl.playbackRate = targetRate;
          slot.codecLabel = String(data.codec || "MP4").toUpperCase();
          slot.mediaReady = false;
          slot.loopCompleted = false;
          slot.lastVideoTime = 0;
          slot.card?.classList.remove("is-looped");
          slot.statusBar.textContent = useTranscode
            ? `左眼转码中 (${resolvedTopic})…`
            : `加载左眼 (${slot.codecLabel})…`;
          updateToolbarUI();

          slot.videoEl.onloadeddata = () => {
            if (token !== slot.token) return;
            slot.mediaReady = true;
            const rateNow = effectiveRateForSlot(slot);
            slot.videoEl.defaultPlaybackRate = rateNow;
            slot.videoEl.playbackRate = rateNow;
            slot.statusBar.textContent = formatPlayingStatus(slot, rateNow);
            updateToolbarUI();
            if (!allPaused && (focusedSlotIndex < 0 || focusedSlotIndex === slot.index)) {
              slot.videoEl.play().catch(() => {});
            }
          };
          slot.videoEl.onplaying = () => {
            if (token !== slot.token) return;
            if (!slot.mediaReady) {
              slot.mediaReady = true;
              updateToolbarUI();
            }
            const rateNow = effectiveRateForSlot(slot);
            slot.videoEl.playbackRate = rateNow;
            slot.statusBar.textContent = formatPlayingStatus(slot, rateNow);
          };
          slot.videoEl.ontimeupdate = () => {
            if (token !== slot.token || slot.loopCompleted) return;
            const dur = slot.videoEl.duration;
            const cur = slot.videoEl.currentTime || 0;
            if (!Number.isFinite(dur) || dur <= 0) return;
            const playing = !slot.videoEl.paused;
            const wrapped = playing && slot.lastVideoTime >= dur * 0.7 && cur <= Math.min(1.5, dur * 0.25);
            const nearEnd = playing && cur >= dur - Math.min(0.6, dur * 0.08);
            slot.lastVideoTime = cur;
            if (wrapped || nearEnd) {
              slot.loopCompleted = true;
              slot.videoEl.ontimeupdate = null;
              slot.card?.classList.add("is-looped");
              if (!slot.decision) {
                slot.statusBar.textContent = formatPlayingStatus(slot);
              }
            }
          };
          slot.videoEl.onerror = () => {
            if (token !== slot.token) return;
            if (data.codec === "h265" && !retriedTranscode && data.ffmpegAvailable) {
              retriedTranscode = true;
              useTranscode = true;
              startMP4();
              return;
            }
            slot.videoEl.hidden = true;
            slot.placeholderEl.hidden = false;
            slot.placeholderEl.textContent = data.codec === "h265" && !data.ffmpegAvailable
              ? "浏览器不支持 H.265 且未检测到 ffmpeg"
              : `播放失败 (${data.codec || "未知"})`;
            slot.statusBar.textContent = slot.placeholderEl.textContent;
          };
          slot.videoEl.src = playUrl;
          if (!allPaused && (focusedSlotIndex < 0 || focusedSlotIndex === slot.index)) {
            slot.videoEl.play().catch(() => {});
          }
        };

        startMP4();
        return;
      }

      // MJPEG 回退
      slot.videoEl.hidden = true;
      slot.placeholderEl.hidden = true;
      slot.imgEl.hidden = false;
      slot.statusBar.textContent = `加载图像流 (${String(data.codec || "MJPEG").toUpperCase()})…`;
      slot.imgEl.onload = () => {
        if (token !== slot.token) return;
        slot.mediaReady = true;
        slot.statusBar.textContent = `左眼 · ${String(data.codec || "MJPEG").toUpperCase()}（图像流不支持倍速）`;
        updateToolbarUI();
      };
      slot.imgEl.onerror = () => {
        if (token !== slot.token) return;
        slot.imgEl.hidden = true;
        slot.placeholderEl.hidden = false;
        slot.placeholderEl.textContent = "图像流读取失败";
        slot.statusBar.textContent = "图像流读取失败";
      };
      slot.imgEl.src = `/api/video/play?${playBaseQuery}`;
    } catch (err) {
      releaseOnce();
      if (err?.name === "AbortError" || token !== slot.token) return;
      slot.placeholderEl.textContent = err?.message || "视频探测失败";
      slot.placeholderEl.hidden = false;
      slot.statusBar.textContent = slot.placeholderEl.textContent;
    } finally {
      if (slot.probeController === controller) {
        slot.probeController = null;
      }
    }
  }

  function peekNextBatchFiles(limit) {
    const latestMap = new Map((getEpisodes() || []).map((ep) => [ep.id, ep]));
    const files = [];
    for (const candidateId of queue) {
      if (files.length >= limit) break;
      if (activeIds.has(candidateId) || skippedIds.has(candidateId)) continue;
      const ep = latestMap.get(candidateId);
      if (!ep || ep.uploaded || ep.error || !ep.fileName) continue;
      if (isEpisodeReserved?.(ep.id)) continue;
      if (taskFilter && extractTaskName(ep) !== taskFilter) continue;
      if (scopeMode === "pending" && ep.status !== "pending") continue;
      files.push(joinFilePath(ep.directory, ep.fileName));
    }
    return files;
  }

  function scheduleNextBatchPrefetch() {
    if (!el.uploadQcDialog?.open) return;
    const nextFiles = peekNextBatchFiles(slotCount);
    if (nextFiles.length > 0) {
      prefetchActive = true;
      prefetcher.schedule(nextFiles);
    }
  }

  function loadNextBatch() {
    exitFocusSlot({ resumeOthers: false });
    batchLoadedAt = Date.now();
    let loaded = 0;
    for (const slot of slots) {
      const nextEp = popNextEpisode();
      if (nextEp) loaded++;
      void loadEpisodeIntoSlot(slot, nextEp);
    }
    if (loaded === 0) {
      cancelPrefetchOnce();
      showNotice(skippedIds.size > 0
        ? `其余 ${skippedIds.size} 条已跳过（关闭重开或切换队列范围可复查）。`
        : "当前目录中没有其他待质检数据。");
    } else {
      scheduleNextBatchPrefetch();
    }
    updateToolbarUI();
  }

  function checkBatchCompleteAndAdvance() {
    const occupied = slots.filter((s) => s.episode);
    if (occupied.length === 0) return false;
    if (occupied.some((s) => s.busy || !s.decision)) return false;
    // 本批全部条目已完成判定，自动加载下一批
    loadNextBatch();
    return true;
  }

  function markSlotDecided(slot, decision, noticeDetail = "") {
    if (!slot) return;
    if (focusedSlotIndex === slot.index) {
      exitFocusSlot({ resumeOthers: true });
    }
    if (slot.episode) {
      activeIds.delete(slot.episode.id);
    }
    releaseSlotMedia(slot);
    slot.busy = false;
    slot.decision = decision;
    setSlotButtonsDisabled(slot, true);
    slot.card.classList.add("is-decided", `is-decided-${decision}`);

    if (decision === "pass") {
      slot.badgeEl.className = "badge badge-ok";
      slot.badgeEl.textContent = "合格";
      slot.placeholderEl.textContent = "已标记合格，等待本批其余条目完成…";
      slot.statusBar.textContent = noticeDetail || "已标记合格";
    } else if (decision === "fail") {
      slot.badgeEl.className = "badge badge-err";
      slot.badgeEl.textContent = "不合格";
      slot.placeholderEl.textContent = "已标记不合格：整个 UUID 目录已移入 fail_data，不会上传。";
      slot.statusBar.textContent = noticeDetail || "不合格 · 不上传（已移入 fail_data）";
    } else {
      slot.badgeEl.className = "badge";
      slot.badgeEl.textContent = "已跳过";
      slot.placeholderEl.textContent = "已跳过本条，等待本批其余条目完成…";
      slot.statusBar.textContent = "已跳过";
    }
    slot.placeholderEl.hidden = false;
    updateToolbarUI();
    checkBatchCompleteAndAdvance();
  }

  function rebuildGridAndQueue(startEpisodeId = "") {
    destroyAllSlots();
    skippedIds.clear();
    batchLoadedAt = Date.now();
    const allEpisodes = getEpisodes();
    if (startEpisodeId) {
      const targetEp = (allEpisodes || []).find((ep) => ep?.id === startEpisodeId);
      if (targetEp) {
        if (scopeMode === "pending" && targetEp.status !== "pending" && !targetEp.uploaded && !targetEp.error && targetEp.fileName) {
          scopeMode = "unuploaded";
        }
        if (taskFilter && extractTaskName(targetEp) !== taskFilter) {
          taskFilter = "";
        }
      }
    }
    syncTaskFilterOptions(allEpisodes);
    const candidates = filterCandidates(allEpisodes);
    queue = candidates.map((ep) => ep.id);

    if (startEpisodeId) {
      const idx = queue.indexOf(startEpisodeId);
      if (idx > 0) {
        queue.splice(idx, 1);
        queue.unshift(startEpisodeId);
      } else if (idx === -1) {
        queue.unshift(startEpisodeId);
      }
    }

    const frag = document.createDocumentFragment();
    slots = [];
    for (let i = 0; i < slotCount; i++) {
      const slot = createSlotCard(i);
      slots.push(slot);
      frag.appendChild(slot.card);
    }
    el.uploadQcGrid.replaceChildren(frag);
    updateToolbarUI();

    for (const slot of slots) {
      const nextEp = popNextEpisode();
      void loadEpisodeIntoSlot(slot, nextEp);
    }
    scheduleNextBatchPrefetch();
  }

  function adjustSlotCount(nextCount) {
    if (!VALID_SLOTS.includes(nextCount) || nextCount === slotCount) return;
    exitFocusSlot({ resumeOthers: false });
    slotCount = nextCount;
    writeStoredNumber(STORAGE_SLOTS_KEY, slotCount);
    if (!el.uploadQcDialog?.open) {
      updateToolbarUI();
      return;
    }
    if (nextCount > slots.length) {
      const frag = document.createDocumentFragment();
      const added = [];
      for (let i = slots.length; i < nextCount; i++) {
        const slot = createSlotCard(i);
        slots.push(slot);
        added.push(slot);
        frag.appendChild(slot.card);
      }
      el.uploadQcGrid.appendChild(frag);
      for (const slot of added) {
        void loadEpisodeIntoSlot(slot, popNextEpisode());
      }
      scheduleNextBatchPrefetch();
    } else {
      let returnedToQueue = false;
      while (slots.length > nextCount) {
        const removed = slots.pop();
        if (removed.episode && !removed.decision && !removed.busy) {
          activeIds.delete(removed.episode.id);
          queue.unshift(removed.episode.id);
          returnedToQueue = true;
        }
        releaseSlotMedia(removed);
        removed.card.remove();
      }
      if (!checkBatchCompleteAndAdvance() && returnedToQueue) {
        scheduleNextBatchPrefetch();
      }
    }
    updateToolbarUI();
  }

  async function handleSlotAction(slotIndex, action) {
    const slot = slots[slotIndex];
    if (!slot || slot.busy || undoing || !slot.episode || slot.decision) return;
    const ep = slot.episode;
    showError("");

    if (action === "skip") {
      skippedIds.add(ep.id);
      markSlotDecided(slot, "skip");
      return;
    }

    if (action !== "pass" && action !== "fail") return;
    const myEpoch = sessionEpoch;
    slot.busy = true;
    setSlotButtonsDisabled(slot, true);
    slot.statusBar.textContent = action === "pass" ? "正在保存合格…" : "正在归档不合格…";
    updateToolbarUI();

    // 涉及目录迁入/迁出 fail_data 前先释放视频占用，避免 Windows 下文件句柄阻塞目录重命名
    const willMoveDir = action === "fail" || ep.status === "fail";
    if (willMoveDir) {
      releaseSlotMedia(slot);
    }

    try {
      const res = await apiJSON("/api/upload/review", "POST", {
        id: ep.id,
        status: action,
        startedAt: slot.startedAt || undefined
      });
      if (res.patch) {
        onPatchUpdated?.(res.patch);
      } else if (res.state) {
        onStateUpdated?.(res.state);
      }
      if (myEpoch !== sessionEpoch || !el.uploadQcDialog?.open) {
        return;
      }
      if (action === "pass") {
        sessionStats.pass++;
      } else {
        sessionStats.fail++;
      }
      undoStack.push({ id: ep.id, status: action });
      if (undoStack.length > 50) undoStack.shift();

      if (res.warning) {
        showNotice(`${ep.id} · ${action === "pass" ? "已标记合格" : "已标记不合格（已移入 fail_data）"}（${res.warning}）`);
      }

      // 若提交期间被缩减路数移出当前 slots，仅释放 activeIds 并刷新工具栏，不操作已卸载卡片
      if (!slots.includes(slot)) {
        activeIds.delete(ep.id);
        updateToolbarUI();
        return;
      }

      markSlotDecided(slot, action, res.warning || "");
    } catch (err) {
      if (myEpoch !== sessionEpoch || !el.uploadQcDialog?.open) {
        return;
      }
      if (!slots.includes(slot)) {
        activeIds.delete(ep.id);
        queue.unshift(ep.id);
        updateToolbarUI();
        return;
      }
      slot.busy = false;
      setSlotButtonsDisabled(slot, false);
      showError(`${ep.id} 质检失败：${err?.message || "未知错误"}`);
      slot.statusBar.textContent = `提交失败：${err?.message || "请重试"}`;
      updateToolbarUI();
      if (willMoveDir) {
        // 归档/移回失败后恢复视频加载
        void loadEpisodeIntoSlot(slot, ep);
      }
    }
  }

  async function handleUndo() {
    if (undoing || batchPassing || undoStack.length === 0) return;
    const myEpoch = sessionEpoch;
    undoing = true;
    const last = undoStack[undoStack.length - 1];
    showError("");
    updateToolbarUI();
    try {
      const res = await apiJSON("/api/upload/review/undo", "POST", { id: last.id });
      if (res.patch) {
        onPatchUpdated?.(res.patch);
      } else if (res.state) {
        onStateUpdated?.(res.state);
      }
      if (myEpoch !== sessionEpoch || !el.uploadQcDialog?.open) {
        return;
      }
      undoStack.pop();
      if (last.status === "pass" && sessionStats.pass > 0) sessionStats.pass--;
      if (last.status === "fail" && sessionStats.fail > 0) sessionStats.fail--;
      skippedIds.delete(last.id);
      const undoneEp = res.episode || { id: last.id };
      const matchesTask = !taskFilter || extractTaskName(undoneEp) === taskFilter;
      const warnSuffix = res.warning ? `（${res.warning}）` : "";
      if (!matchesTask) {
        showNotice(`已撤销最近一次质检（属于任务 ${extractTaskName(undoneEp) || "其他"}，已恢复为待检）：${last.id}${warnSuffix}`);
      } else {
        showNotice(`已撤销最近一次质检，目录已恢复：${last.id}${warnSuffix}`);
        const sameBatchSlot = slots.find((s) => s.episode?.id === last.id && s.decision);
        const emptySlot = slots.find((s) => !s.episode);
        if (sameBatchSlot && res.episode) {
          void loadEpisodeIntoSlot(sameBatchSlot, res.episode);
        } else if (emptySlot && res.episode) {
          void loadEpisodeIntoSlot(emptySlot, res.episode);
        } else {
          queue.unshift(last.id);
          scheduleNextBatchPrefetch();
        }
      }
    } catch (err) {
      if (myEpoch !== sessionEpoch || !el.uploadQcDialog?.open) {
        return;
      }
      showError(`撤销失败：${err?.message || "未知错误"}`);
    } finally {
      undoing = false;
      if (myEpoch === sessionEpoch && el.uploadQcDialog?.open) {
        updateToolbarUI();
      }
    }
  }

  async function handlePassRemaining({ fromKeyboard = false } = {}) {
    if (batchPassing || undoing) return;
    if (fromKeyboard && Date.now() - batchLoadedAt < BATCH_ENTER_COOLDOWN_MS) {
      return;
    }
    const targets = slots.filter((s) => s.episode && !s.decision && !s.busy && s.mediaReady);
    if (targets.length === 0) return;
    batchPassing = true;
    updateToolbarUI();
    try {
      await Promise.allSettled(targets.map((s) => handleSlotAction(s.index, "pass")));
    } finally {
      batchPassing = false;
      updateToolbarUI();
    }
  }

  function restartVideos() {
    for (const slot of slots) {
      if (!slot.videoEl || slot.videoEl.hidden || slot.decision) continue;
      if (focusedSlotIndex >= 0 && slot.index !== focusedSlotIndex) continue;
      try {
        slot.lastVideoTime = 0;
        slot.videoEl.currentTime = 0;
        if (!allPaused) {
          slot.videoEl.playbackRate = effectiveRateForSlot(slot);
          slot.videoEl.play().catch(() => {});
        }
      } catch (_) {
        // 忽略尚未就绪的媒体 seek 异常
      }
    }
  }

  function toggleAllPlayPause() {
    allPaused = !allPaused;
    for (const slot of slots) {
      if (!slot.videoEl || slot.videoEl.hidden) continue;
      if (focusedSlotIndex >= 0 && slot.index !== focusedSlotIndex) continue;
      if (allPaused) {
        slot.videoEl.pause();
      } else {
        slot.videoEl.playbackRate = effectiveRateForSlot(slot);
        slot.videoEl.play().catch(() => {});
      }
    }
    updateToolbarUI();
  }

  function seekAllVideos(deltaSeconds) {
    for (const slot of slots) {
      if (!slot.videoEl || slot.videoEl.hidden || slot.decision) continue;
      if (focusedSlotIndex >= 0 && slot.index !== focusedSlotIndex) continue;
      const dur = Number.isFinite(slot.videoEl.duration) ? slot.videoEl.duration : 0;
      const next = Math.max(0, Math.min(dur > 0 ? dur : Infinity, (slot.videoEl.currentTime || 0) + deltaSeconds));
      try {
        slot.lastVideoTime = next;
        slot.videoEl.currentTime = next;
      } catch (_) {
        // 忽略尚未就绪的媒体 seek 异常
      }
    }
  }

  function bindEvents() {
    if (bound) return;
    bound = true;

    el.uploadQcSlotGroup?.addEventListener("click", (evt) => {
      const btn = evt.target.closest("[data-qc-slots]");
      if (!btn) return;
      adjustSlotCount(Number(btn.dataset.qcSlots));
    });

    el.uploadQcSpeedGroup?.addEventListener("click", (evt) => {
      const btn = evt.target.closest("[data-qc-rate]");
      if (!btn) return;
      const rate = Number(btn.dataset.qcRate);
      if (!VALID_RATES.includes(rate)) return;
      if (focusedSlotIndex >= 0) {
        focusedRate = rate;
        const target = slots[focusedSlotIndex];
        if (target?.videoEl && !target.videoEl.hidden) {
          target.videoEl.defaultPlaybackRate = focusedRate;
          target.videoEl.playbackRate = focusedRate;
          syncSlotRateLabel(target, focusedRate);
        }
        updateToolbarUI();
        return;
      }
      playbackRate = rate;
      writeStoredNumber(STORAGE_RATE_KEY, playbackRate);
      applyPlaybackRateToAll();
      updateToolbarUI();
      for (const slot of slots) {
        if (slot.episode && slot.videoEl && !slot.videoEl.hidden) {
          syncSlotRateLabel(slot, playbackRate);
        }
      }
    });

    el.uploadQcScopeSelect?.addEventListener("change", () => {
      scopeMode = el.uploadQcScopeSelect.value === "unuploaded" ? "unuploaded" : "pending";
      rebuildGridAndQueue();
    });

    el.uploadQcTaskSelect?.addEventListener("change", () => {
      taskFilter = el.uploadQcTaskSelect.value || "";
      rebuildGridAndQueue();
    });

    el.uploadQcPassRestBtn?.addEventListener("click", () => {
      void handlePassRemaining();
    });

    el.uploadQcTogglePlayBtn?.addEventListener("click", () => {
      toggleAllPlayPause();
    });

    el.uploadQcUndoBtn?.addEventListener("click", () => {
      void handleUndo();
    });

    el.uploadQcGrid?.addEventListener("click", (evt) => {
      const btn = evt.target.closest("[data-qc-action]");
      if (!btn) return;
      const idx = Number(btn.dataset.slotIndex);
      const action = btn.dataset.qcAction;
      if (Number.isInteger(idx)) {
        void handleSlotAction(idx, action);
      }
    });

    el.uploadQcGrid?.addEventListener("dblclick", (evt) => {
      if (evt.target.closest("button")) return;
      const stage = evt.target.closest(".qc-stage");
      if (!stage) return;
      evt.preventDefault();
      if (document.fullscreenElement) {
        document.exitFullscreen?.().catch(() => {});
      }
      const card = stage.closest(".qc-card");
      const idx = Number(card?.dataset.slotIndex);
      if (Number.isInteger(idx)) {
        toggleFocusSlot(idx);
      }
    });

    // Chromium 下按 Esc 会触发 dialog 的 cancel 事件，放大态时先退出单路放大而非直接关闭弹窗
    el.uploadQcDialog?.addEventListener("cancel", (evt) => {
      if (focusedSlotIndex >= 0) {
        evt.preventDefault();
        exitFocusSlot({ resumeOthers: true });
      }
    });

    el.uploadQcDialog?.addEventListener("keydown", (evt) => {
      if (!el.uploadQcDialog.open) return;
      if (evt.ctrlKey || evt.metaKey || evt.altKey) return;
      const tag = evt.target?.tagName;
      if (tag === "INPUT" || tag === "SELECT" || tag === "TEXTAREA") return;

      if (evt.key === "Escape" && focusedSlotIndex >= 0) {
        evt.preventDefault();
        exitFocusSlot({ resumeOthers: true });
        return;
      }
      if (evt.key === "Enter") {
        evt.preventDefault();
        if (focusedSlotIndex >= 0) {
          const target = slots[focusedSlotIndex];
          if (!batchPassing && !undoing && target?.mediaReady) {
            void handleSlotAction(focusedSlotIndex, "pass");
          }
        } else {
          void handlePassRemaining({ fromKeyboard: true });
        }
        return;
      }
      if (evt.key === "r" || evt.key === "R") {
        evt.preventDefault();
        restartVideos();
        return;
      }
      if (evt.key === " " || evt.code === "Space") {
        evt.preventDefault();
        toggleAllPlayPause();
        return;
      }
      if (evt.key === "ArrowLeft") {
        evt.preventDefault();
        seekAllVideos(-3);
        return;
      }
      if (evt.key === "ArrowRight") {
        evt.preventDefault();
        seekAllVideos(3);
        return;
      }
      if (evt.key === "z" || evt.key === "Z") {
        evt.preventDefault();
        void handleUndo();
        return;
      }
      const digitMatch = /^Digit([1-4])$/.exec(evt.code || "");
      if (digitMatch) {
        const idx = Number(digitMatch[1]) - 1;
        if (focusedSlotIndex >= 0 && idx !== focusedSlotIndex) {
          return;
        }
        if (idx >= 0 && idx < slots.length) {
          evt.preventDefault();
          void handleSlotAction(idx, evt.shiftKey ? "pass" : "fail");
        }
      }
    });

    el.uploadQcDialog?.addEventListener("close", () => {
      destroyAllSlots();
      allPaused = false;
      batchPassing = false;
      undoing = false;
      showError("");
      showNotice("");
      onDialogClosed?.();
    });

    window.addEventListener("pagehide", () => {
      if (el.uploadQcDialog?.open) {
        close({ beacon: true });
      } else {
        cancelPrefetchOnce({ beacon: true });
      }
    });
  }

  function open(startEpisodeId = "") {
    bindEvents();
    showError("");
    showNotice("");
    allPaused = false;
    batchPassing = false;
    undoing = false;
    sessionStats = { pass: 0, fail: 0 };
    undoStack = [];
    if (!el.uploadQcDialog.open) {
      el.uploadQcDialog.showModal();
    }
    rebuildGridAndQueue(startEpisodeId);
  }

  function close({ beacon = false } = {}) {
    destroyAllSlots({ beacon });
    if (el.uploadQcDialog?.open) {
      el.uploadQcDialog.close();
    }
  }

  return {
    open,
    close
  };
}
