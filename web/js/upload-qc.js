/**
 * 「数据上传」多条数据同时手动质检工作台总控入口。
 * 负责批次队列调度、聚焦放大模式、质检与撤销接口提交、工具栏同步及快捷键绑定；
 * 队列排序与单路媒体生命周期分别拆分在 ./qc/queue.js、./qc/slot-player.js、./qc/prefetch.js。
 */

import { createQCPrefetcher } from "./qc/prefetch.js";
import {
  STORAGE_SLOTS_KEY,
  STORAGE_RATE_KEY,
  VALID_SLOTS,
  VALID_RATES,
  BATCH_ENTER_COOLDOWN_MS,
  extractTaskName,
  readStoredNumber,
  writeStoredNumber,
  collectTaskCounts,
  filterCandidates,
  popNextEpisodeFromQueue,
  peekNextBatchFilesFromQueue
} from "./qc/queue.js";
import { createSlotPlayerController } from "./qc/slot-player.js";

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
  const prefetcher = createQCPrefetcher();
  let noticeTimer = null;
  let syncWaitSlots = new Set();
  let syncWaitTimer = null;
  let cloudTaskHints = { loggedIn: false, tasksCount: 0, byTaskDir: {} };
  let selectedStandardTaskDir = "";
  let taskHintsLoaded = false;

  async function fetchCloudTaskHints() {
    try {
      const data = await apiJSON("/api/upload/tasks", "GET");
      if (data && typeof data === "object") {
        cloudTaskHints = {
          loggedIn: Boolean(data.loggedIn),
          tasksCount: Number(data.tasksCount) || 0,
          byTaskDir: data.byTaskDir && typeof data.byTaskDir === "object" ? data.byTaskDir : {}
        };
        taskHintsLoaded = true;
        renderTaskStandard();
      }
    } catch (_) {
      // 忽略瞬时拉取异常，不影响质检播放
    }
  }

  function renderTaskStandard() {
    if (!el.uploadQcTaskStandard) return;
    const dirs = [];
    const seen = new Set();
    const pushEp = (ep) => {
      if (!ep) return;
      const dir = String(ep.task || extractTaskName(ep) || "").trim();
      if (dir && !seen.has(dir)) {
        seen.add(dir);
        dirs.push(dir);
      }
    };
    if (focusedSlotIndex >= 0 && slots[focusedSlotIndex]?.episode) {
      pushEp(slots[focusedSlotIndex].episode);
    } else {
      for (const s of slots) {
        if (s.episode && !s.decision) pushEp(s.episode);
      }
      if (dirs.length === 0) {
        for (const s of slots) {
          if (s.episode) pushEp(s.episode);
        }
      }
      if (dirs.length === 0 && taskFilter) {
        dirs.push(taskFilter);
      }
    }

    if (dirs.length === 0) {
      el.uploadQcTaskStandard.hidden = true;
      return;
    }

    if (!selectedStandardTaskDir || !dirs.includes(selectedStandardTaskDir)) {
      selectedStandardTaskDir = dirs[0];
    }
    const activeDir = selectedStandardTaskDir;
    const std = cloudTaskHints.byTaskDir?.[activeDir] || null;

    if (el.uploadQcTaskStandardTabs) {
      if (dirs.length > 1) {
        const frag = document.createDocumentFragment();
        for (const dir of dirs) {
          const itemStd = cloudTaskHints.byTaskDir?.[dir];
          const btn = document.createElement("button");
          btn.type = "button";
          btn.className = `chip-btn qc-task-tab${dir === activeDir ? " is-active" : ""}`;
          btn.dataset.qcStandardTask = dir;
          btn.setAttribute("role", "tab");
          btn.setAttribute("aria-selected", String(dir === activeDir));
          btn.textContent = itemStd?.id || dir;
          btn.title = itemStd ? `${itemStd.id}${itemStd.name ? ` · ${itemStd.name}` : ""}` : dir;
          frag.appendChild(btn);
        }
        el.uploadQcTaskStandardTabs.replaceChildren(frag);
        el.uploadQcTaskStandardTabs.hidden = false;
      } else {
        el.uploadQcTaskStandardTabs.hidden = true;
        el.uploadQcTaskStandardTabs.replaceChildren();
      }
    }

    if (std) {
      if (el.uploadQcTaskStandardTitle) {
        el.uploadQcTaskStandardTitle.textContent = std.name ? `${std.id} · ${std.name}` : (std.id || activeDir);
      }
      if (el.uploadQcTaskStandardMeta) {
        const parts = [];
        if (std.sceneName) parts.push(std.sceneName);
        if (std.suggestedDuration) parts.push(`建议时长：${std.suggestedDuration}`);
        el.uploadQcTaskStandardMeta.textContent = parts.join(" · ");
      }
      if (el.uploadQcTaskStandardText) {
        const hasInstr = Boolean(std.instruction);
        el.uploadQcTaskStandardText.textContent = hasInstr
          ? std.instruction
          : "云端清单暂未提供此任务的任务指令，请联系管理员补充。";
        el.uploadQcTaskStandardText.classList.toggle("is-muted", !hasInstr);
      }
      if (el.uploadQcTaskStandardReview) {
        if (std.reviewStatus || std.reviewNotes) {
          const frag = document.createDocumentFragment();
          if (std.reviewStatus) {
            const strong = document.createElement("strong");
            strong.textContent = `审核：${std.reviewStatus}`;
            frag.appendChild(strong);
          }
          if (std.reviewNotes) {
            const span = document.createElement("span");
            span.textContent = std.reviewNotes;
            frag.appendChild(span);
          }
          el.uploadQcTaskStandardReview.replaceChildren(frag);
          el.uploadQcTaskStandardReview.hidden = false;
        } else {
          el.uploadQcTaskStandardReview.hidden = true;
          el.uploadQcTaskStandardReview.replaceChildren();
        }
      }
    } else {
      if (el.uploadQcTaskStandardTitle) {
        el.uploadQcTaskStandardTitle.textContent = activeDir || "任务描述与操作要求";
      }
      if (el.uploadQcTaskStandardMeta) {
        el.uploadQcTaskStandardMeta.textContent = "";
      }
      if (el.uploadQcTaskStandardText) {
        el.uploadQcTaskStandardText.textContent = !taskHintsLoaded
          ? "正在加载云端任务清单…"
          : !cloudTaskHints.loggedIn
            ? "未登录云端账号，登录后可同步显示任务描述与操作要求。"
            : cloudTaskHints.tasksCount === 0
              ? "云端任务清单为空，请先在数据上传页点击「刷新云端」。"
              : "当前任务目录未匹配到云端任务清单，请核对目录编号或刷新云端。";
        el.uploadQcTaskStandardText.classList.add("is-muted");
      }
      if (el.uploadQcTaskStandardReview) {
        el.uploadQcTaskStandardReview.hidden = true;
        el.uploadQcTaskStandardReview.replaceChildren();
      }
    }
    el.uploadQcTaskStandard.hidden = false;
  }

  function clearSyncWait() {
    syncWaitSlots.clear();
    if (syncWaitTimer) {
      clearTimeout(syncWaitTimer);
      syncWaitTimer = null;
    }
  }

  function maybeFinishSyncStart() {
    if (syncWaitSlots.size === 0) return;
    for (const s of Array.from(syncWaitSlots)) {
      if (!slots.includes(s) || !s.episode || s.decision || s.mediaReady || s.mediaError) {
        syncWaitSlots.delete(s);
      }
    }
    if (syncWaitSlots.size === 0) {
      clearSyncWait();
      restartVideos({ respectPaused: true });
    }
  }

  function effectiveRateForSlot(slot) {
    return focusedSlotIndex === slot.index ? focusedRate : playbackRate;
  }

  const slotPlayer = createSlotPlayerController({
    isDialogOpen: () => Boolean(el.uploadQcDialog?.open),
    getEffectiveRate: effectiveRateForSlot,
    shouldAutoPlaySlot: (slot) => !allPaused && syncWaitSlots.size === 0 && (focusedSlotIndex < 0 || focusedSlotIndex === slot.index),
    formatSecHMS,
    QC_LABELS,
    onSlotMediaChanged: () => {
      updateToolbarUI();
      maybeFinishSyncStart();
    }
  });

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
    const taskCounts = collectTaskCounts(episodes, { scopeMode, isEpisodeReserved });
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
        slotPlayer.syncSlotRateLabel(slot, playbackRate);
        if (resumeOthers && !allPaused && !slot.videoEl.ended) {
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
        slotPlayer.syncSlotRateLabel(slot, focusedRate);
        if (!allPaused && !slot.videoEl.ended) {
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
    clearSyncWait();
    exitFocusSlot({ resumeOthers: false });
    prefetchActive = false;
    prefetcher.cancel({ beacon, all: true });
    for (const slot of slots) {
      slotPlayer.releaseSlotMedia(slot);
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
    if (el.uploadQcRestartBtn) {
      const hasPlayableVideo = slots.some((s) =>
        s.episode && !s.decision && s.videoEl && !s.videoEl.hidden &&
        (focusedSlotIndex < 0 || s.index === focusedSlotIndex)
      );
      el.uploadQcRestartBtn.disabled = !hasPlayableVideo;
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
    renderTaskStandard();
  }

  function popNextEpisode() {
    return popNextEpisodeFromQueue(queue, getEpisodes(), {
      activeIds,
      skippedIds,
      scopeMode,
      taskFilter,
      isEpisodeReserved
    });
  }

  function scheduleNextBatchPrefetch() {
    if (!el.uploadQcDialog?.open) return;
    // 1 路模式预热下 2 条，确保连续快速判定时仍保持零等待秒开
    const prefetchCount = Math.max(slotCount, 2);
    const nextFiles = peekNextBatchFilesFromQueue(queue, getEpisodes(), prefetchCount, {
      activeIds,
      skippedIds,
      scopeMode,
      taskFilter,
      isEpisodeReserved
    });
    if (nextFiles.length > 0) {
      prefetchActive = true;
      prefetcher.schedule(nextFiles);
    }
  }

  function loadNextBatch() {
    clearSyncWait();
    exitFocusSlot({ resumeOthers: false });
    batchLoadedAt = Date.now();
    let loaded = 0;
    for (const slot of slots) {
      const nextEp = popNextEpisode();
      if (nextEp) loaded++;
      void slotPlayer.loadEpisodeIntoSlot(slot, nextEp, activeIds);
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
    slotPlayer.releaseSlotMedia(slot);
    slotPlayer.renderSlotDecided(slot, decision, noticeDetail);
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
    const candidates = filterCandidates(allEpisodes, { scopeMode, taskFilter, isEpisodeReserved });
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
      const slot = slotPlayer.createSlotCard(i);
      slots.push(slot);
      frag.appendChild(slot.card);
    }
    el.uploadQcGrid.replaceChildren(frag);
    updateToolbarUI();

    for (const slot of slots) {
      void slotPlayer.loadEpisodeIntoSlot(slot, popNextEpisode(), activeIds);
    }
    scheduleNextBatchPrefetch();
  }

  function adjustSlotCount(nextCount) {
    if (!VALID_SLOTS.includes(nextCount) || nextCount === slotCount) return;
    clearSyncWait();
    exitFocusSlot({ resumeOthers: false });
    slotCount = nextCount;
    writeStoredNumber(STORAGE_SLOTS_KEY, slotCount);
    if (!el.uploadQcDialog?.open) {
      updateToolbarUI();
      return;
    }
    if (nextCount > slots.length) {
      // 切换扩容时先将已有视频归零暂停，等新槽位（及仍在加载中的旧槽位）首帧就绪后全部统一从 0:00 同步播放
      const pendingSync = [];
      for (const slot of slots) {
        if (!slot.episode || slot.decision) continue;
        if (!slot.mediaReady && !slot.mediaError) {
          pendingSync.push(slot);
        }
        if (!slot.videoEl || slot.videoEl.hidden) continue;
        try {
          slot.loopCompleted = false;
          slot.lastVideoTime = 0;
          slot.card?.classList.remove("is-looped");
          slot.videoEl.pause();
          slot.videoEl.currentTime = 0;
          slotPlayer.syncSlotRateLabel(slot, effectiveRateForSlot(slot));
        } catch (_) {
          // 忽略尚未就绪的媒体 seek 异常
        }
      }
      const frag = document.createDocumentFragment();
      const added = [];
      for (let i = slots.length; i < nextCount; i++) {
        const slot = slotPlayer.createSlotCard(i);
        slots.push(slot);
        added.push(slot);
        frag.appendChild(slot.card);
      }
      el.uploadQcGrid.appendChild(frag);
      for (const slot of added) {
        const nextEp = popNextEpisode();
        if (nextEp) {
          pendingSync.push(slot);
        }
        void slotPlayer.loadEpisodeIntoSlot(slot, nextEp, activeIds);
      }
      if (pendingSync.length === 0) {
        restartVideos({ respectPaused: true });
      } else {
        syncWaitSlots = new Set(pendingSync);
        syncWaitTimer = setTimeout(() => {
          clearSyncWait();
          restartVideos({ respectPaused: true });
        }, 3000);
        maybeFinishSyncStart();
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
        slotPlayer.releaseSlotMedia(removed);
        removed.card.remove();
      }
      if (!checkBatchCompleteAndAdvance()) {
        restartVideos({ respectPaused: true });
        if (returnedToQueue) {
          scheduleNextBatchPrefetch();
        }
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
    slotPlayer.setSlotButtonsDisabled(slot, true);
    slot.statusBar.textContent = action === "pass" ? "正在保存合格…" : "正在归档不合格…";
    updateToolbarUI();

    // 涉及目录迁入/迁出 fail_data 前先释放视频占用，避免 Windows 下文件句柄阻塞目录重命名
    const willMoveDir = action === "fail" || ep.status === "fail";
    if (willMoveDir) {
      slotPlayer.releaseSlotMedia(slot);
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
      slotPlayer.setSlotButtonsDisabled(slot, false);
      showError(`${ep.id} 质检失败：${err?.message || "未知错误"}`);
      slot.statusBar.textContent = `提交失败：${err?.message || "请重试"}`;
      updateToolbarUI();
      if (willMoveDir) {
        void slotPlayer.loadEpisodeIntoSlot(slot, ep, activeIds);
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
          void slotPlayer.loadEpisodeIntoSlot(sameBatchSlot, res.episode, activeIds);
        } else if (emptySlot && res.episode) {
          void slotPlayer.loadEpisodeIntoSlot(emptySlot, res.episode, activeIds);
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

  function restartVideos({ respectPaused = false } = {}) {
    clearSyncWait();
    let restarted = false;
    const shouldPlay = !respectPaused || !allPaused;
    for (const slot of slots) {
      if (!slot.videoEl || slot.videoEl.hidden || slot.decision) continue;
      if (focusedSlotIndex >= 0 && slot.index !== focusedSlotIndex) continue;
      try {
        slot.loopCompleted = false;
        slot.lastVideoTime = 0;
        slot.card?.classList.remove("is-looped");
        const rate = effectiveRateForSlot(slot);
        slot.videoEl.currentTime = 0;
        slot.videoEl.playbackRate = rate;
        slotPlayer.syncSlotRateLabel(slot, rate);
        if (shouldPlay) {
          slot.videoEl.play().catch(() => {});
        } else {
          slot.videoEl.pause();
        }
        restarted = true;
      } catch (_) {
        // 忽略尚未就绪的媒体 seek 异常
      }
    }
    if (restarted && !respectPaused && allPaused) {
      allPaused = false;
      updateToolbarUI();
    }
  }

  function toggleAllPlayPause() {
    clearSyncWait();
    allPaused = !allPaused;
    for (const slot of slots) {
      if (!slot.videoEl || slot.videoEl.hidden) continue;
      if (focusedSlotIndex >= 0 && slot.index !== focusedSlotIndex) continue;
      if (allPaused) {
        slot.videoEl.pause();
      } else if (!slot.videoEl.ended) {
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
          slotPlayer.syncSlotRateLabel(target, focusedRate);
        }
        updateToolbarUI();
        return;
      }
      playbackRate = rate;
      writeStoredNumber(STORAGE_RATE_KEY, playbackRate);
      for (const slot of slots) {
        if (slot.videoEl && !slot.videoEl.hidden) {
          slot.videoEl.defaultPlaybackRate = playbackRate;
          slot.videoEl.playbackRate = playbackRate;
          if (slot.episode) {
            slotPlayer.syncSlotRateLabel(slot, playbackRate);
          }
        }
      }
      updateToolbarUI();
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

    el.uploadQcRestartBtn?.addEventListener("click", () => {
      restartVideos();
    });

    el.uploadQcUndoBtn?.addEventListener("click", () => {
      void handleUndo();
    });

    el.uploadQcTaskStandardTabs?.addEventListener("click", (evt) => {
      const btn = evt.target.closest("[data-qc-standard-task]");
      if (!btn) return;
      selectedStandardTaskDir = btn.dataset.qcStandardTask || "";
      renderTaskStandard();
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
    selectedStandardTaskDir = "";
    rebuildGridAndQueue(startEpisodeId);
    void fetchCloudTaskHints();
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
