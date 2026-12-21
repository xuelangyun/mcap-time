/**
 * 批量质检单路槽位卡片构建与媒体生命周期管理（探测限流、MP4/转码回退、MJPEG、循环一轮判定与句柄释放）。
 */

import { joinFilePath } from "./queue.js";

export function createSlotPlayerController({
  isDialogOpen,
  getEffectiveRate,
  shouldAutoPlaySlot,
  formatSecHMS,
  QC_LABELS,
  onSlotMediaChanged
}) {
  let activeProbes = 0;
  const maxConcurrentProbes = 4; // SSD 场景放开 4 路并行探测，命中预热缓存时零磁盘读取
  const probeWaiters = [];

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

  function formatPlayingStatus(slot, rateOverride = null) {
    const rateNow = rateOverride ?? getEffectiveRate(slot);
    const base = `左眼 · ${slot.codecLabel || "MP4"} · ${rateNow}x`;
    return slot.loopCompleted ? `${base} · 已看1轮` : base;
  }

  function syncSlotRateLabel(slot, rate) {
    if (!slot?.statusBar) return;
    if (/^左眼 · /.test(slot.statusBar.textContent)) {
      slot.statusBar.textContent = formatPlayingStatus(slot, rate);
    }
  }

  function setSlotButtonsDisabled(slot, disabled) {
    slot.passBtn.disabled = disabled;
    slot.failBtn.disabled = disabled;
    slot.skipBtn.disabled = disabled;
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

  function renderSlotDecided(slot, decision, noticeDetail = "") {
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
  }

  async function loadEpisodeIntoSlot(slot, ep, activeIds) {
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
      onSlotMediaChanged?.();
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
    onSlotMediaChanged?.();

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
      if (token !== slot.token || !isDialogOpen()) {
        releaseOnce();
        return;
      }
      const probeQuery = `file=${encodeURIComponent(filePath)}&topic=auto`;
      const resp = await fetch(`/api/video/probe?${probeQuery}`, {
        signal: controller.signal
      });
      const data = await resp.json().catch(() => ({}));
      releaseOnce();
      if (token !== slot.token || !isDialogOpen()) return;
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
          const targetRate = getEffectiveRate(slot);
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
          onSlotMediaChanged?.();

          slot.videoEl.onloadeddata = () => {
            if (token !== slot.token) return;
            slot.mediaReady = true;
            const rateNow = getEffectiveRate(slot);
            slot.videoEl.defaultPlaybackRate = rateNow;
            slot.videoEl.playbackRate = rateNow;
            slot.statusBar.textContent = formatPlayingStatus(slot, rateNow);
            onSlotMediaChanged?.();
            if (shouldAutoPlaySlot(slot)) {
              slot.videoEl.play().catch(() => {});
            }
          };
          slot.videoEl.onplaying = () => {
            if (token !== slot.token) return;
            if (!slot.mediaReady) {
              slot.mediaReady = true;
              onSlotMediaChanged?.();
            }
            const rateNow = getEffectiveRate(slot);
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
          if (shouldAutoPlaySlot(slot)) {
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
        onSlotMediaChanged?.();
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

  return {
    createSlotCard,
    setSlotButtonsDisabled,
    syncSlotRateLabel,
    releaseSlotMedia,
    renderSlotDecided,
    loadEpisodeIntoSlot
  };
}
