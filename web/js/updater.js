/**
 * 独立的程序自我更新控制器（基于 GitHub Releases + GitHub 加速地址）。
 * 智能时机：
 * - 启动延迟 5 秒且仅在空闲时静默检查，不抢占冷启动 I/O；
 * - 每 30 分钟及切回前台（距上次检查 >= 30 分钟）在空闲时自动静默巡检；
 * - 后台有上传/扫描或前端正在扫盘/手动质检时，自动提示并支持「空闲后自动更新」，不打断业务。
 */

const STORAGE_UPDATE_PROXY_KEY = "mcap-time:update-proxy";
const INITIAL_CHECK_DELAY_MS = 5000;
const AUTO_CHECK_INTERVAL_MS = 30 * 60 * 1000;

function readStoredProxy() {
  try {
    return localStorage.getItem(STORAGE_UPDATE_PROXY_KEY) || "";
  } catch (_) {
    return "";
  }
}

function writeStoredProxy(val) {
  try {
    if (val) {
      localStorage.setItem(STORAGE_UPDATE_PROXY_KEY, val);
    } else {
      localStorage.removeItem(STORAGE_UPDATE_PROXY_KEY);
    }
  } catch (_) {
    // 忽略隐私模式存储限制
  }
}

export function createUpdaterController({ el, formatBytes, getPageBusyReason, onBeforeRestart }) {
  let latestStatus = null;
  let pollTimer = null;
  let autoCheckTimer = null;
  let lastAutoCheckAt = 0;
  let restartOverlayShown = false;

  function currentBusyReason(st) {
    const pageReason = typeof getPageBusyReason === "function" ? (getPageBusyReason() || "") : "";
    const serverReason = st?.busy ? (st.busyReason || "后台任务运行中") : "";
    if (pageReason && serverReason) return `${pageReason}；${serverReason}`;
    return pageReason || serverReason;
  }

  function setError(msg) {
    if (!el.updateError) return;
    el.updateError.textContent = msg || "";
    el.updateError.hidden = !msg;
  }

  function renderHeaderButton(st) {
    if (!el.updateBtn) return;
    el.updateBtn.hidden = false;
    const curVer = st?.currentVersion || "";
    if (st?.phase === "waiting_idle") {
      el.updateBtn.classList.add("has-update");
      el.updateBtn.textContent = `等待空闲更新 ${st.latest?.tagName || ""}`.trim();
      el.updateBtn.title = st.message || "当前任务结束后将自动更新并重启";
      return;
    }
    if (st?.hasUpdate && st?.latest?.tagName) {
      el.updateBtn.classList.add("has-update");
      el.updateBtn.textContent = `发现新版本 ${st.latest.tagName}`;
      el.updateBtn.title = `当前 ${curVer}，点击查看更新并手动升级`;
    } else {
      el.updateBtn.classList.remove("has-update");
      el.updateBtn.textContent = curVer ? `版本 ${curVer}` : "检查更新";
      el.updateBtn.title = "检查 GitHub 新版本";
    }
  }

  function renderDialog(st) {
    if (!st) return;
    latestStatus = st;
    renderHeaderButton(st);

    if (el.updateCurrentVer) el.updateCurrentVer.textContent = st.currentVersion || "-";
    if (el.updateLatestVer) {
      el.updateLatestVer.textContent = st.latest?.tagName || (st.phase === "checking" ? "检查中…" : "尚未检查");
    }
    if (el.updatePlatform) {
      el.updatePlatform.textContent = `${st.goos || ""}/${st.goarch || ""}${st.latest?.assetName ? ` · ${st.latest.assetName}` : ""}`;
    }
    if (el.updateReleaseLink) {
      if (st.latest?.htmlUrl) {
        el.updateReleaseLink.href = st.latest.htmlUrl;
        el.updateReleaseLink.hidden = false;
      } else {
        el.updateReleaseLink.hidden = true;
      }
    }
    if (el.updateNotes) {
      const body = st.latest?.body || "";
      el.updateNotes.textContent = body || (st.latest ? "本次发布未附带额外说明，可点击上方 Release 链接查看提交记录。" : "点击「重新检查」获取 GitHub 最新版本信息。");
    }

    const busyReason = currentBusyReason(st);
    const inActiveUpdate = ["checking", "downloading", "extracting", "replacing", "restarting"].includes(st.phase);
    const isWaitingIdle = st.phase === "waiting_idle";

    if (el.updateCheckBtn) {
      el.updateCheckBtn.disabled = inActiveUpdate || isWaitingIdle;
      el.updateCheckBtn.textContent = st.phase === "checking" ? "检查中…" : "重新检查";
    }

    if (el.updateCancelWaitBtn) {
      el.updateCancelWaitBtn.hidden = !isWaitingIdle;
      el.updateCancelWaitBtn.disabled = !isWaitingIdle;
    }

    if (el.updateForceApplyBtn) {
      const showForce = Boolean(st.latest?.downloadUrl && st.canSelfUpdate && !inActiveUpdate && (isWaitingIdle || busyReason));
      el.updateForceApplyBtn.hidden = !showForce;
      el.updateForceApplyBtn.disabled = !showForce;
    }

    if (el.updateApplyBtn) {
      const canClick = Boolean(st.latest?.downloadUrl && st.canSelfUpdate && !inActiveUpdate && !isWaitingIdle);
      el.updateApplyBtn.hidden = isWaitingIdle;
      el.updateApplyBtn.disabled = !canClick;
      if (st.phase === "downloading") {
        el.updateApplyBtn.textContent = "正在下载…";
      } else if (st.phase === "extracting") {
        el.updateApplyBtn.textContent = "正在校验…";
      } else if (st.phase === "replacing") {
        el.updateApplyBtn.textContent = "正在替换…";
      } else if (st.phase === "restarting") {
        el.updateApplyBtn.textContent = "正在重启…";
      } else if (busyReason && st.latest?.tagName) {
        el.updateApplyBtn.textContent = `空闲后自动更新 (${st.latest.tagName})`;
      } else if (st.hasUpdate) {
        el.updateApplyBtn.textContent = `立即更新到 ${st.latest.tagName} 并重启`;
      } else if (st.latest?.tagName) {
        el.updateApplyBtn.textContent = `重新安装 ${st.latest.tagName} 并重启`;
      } else {
        el.updateApplyBtn.textContent = "立即更新并重启";
      }
    }

    if (el.updateEnvNote) {
      if (!st.canSelfUpdate && st.selfUpdateNote) {
        el.updateEnvNote.textContent = st.selfUpdateNote;
        el.updateEnvNote.hidden = false;
      } else if (isWaitingIdle) {
        el.updateEnvNote.textContent = "已排队等待更新：当前上传/扫描结束后将自动下载替换并重启，期间不会占用上传带宽。";
        el.updateEnvNote.hidden = false;
      } else if (busyReason) {
        el.updateEnvNote.textContent = `检测到活跃任务（${busyReason}）：默认等待任务空闲后再下载并重启，避免打断业务；如需立即更新可点「强制立即更新」。`;
        el.updateEnvNote.hidden = false;
      } else {
        el.updateEnvNote.hidden = true;
      }
    }

    if (el.updateProgressWrap) {
      const showProg = ["waiting_idle", "downloading", "extracting", "replacing", "restarting"].includes(st.phase);
      el.updateProgressWrap.hidden = !showProg;
      if (showProg) {
        if (st.phase === "waiting_idle") {
          if (el.updateProgressBar) el.updateProgressBar.removeAttribute("value");
          if (el.updateProgressText) el.updateProgressText.textContent = st.message || "正在等待当前任务空闲…";
        } else {
          const pct = Math.max(0, Math.min(1, Number(st.progress) || 0));
          if (el.updateProgressBar) el.updateProgressBar.value = pct;
          const speedText = st.speedBytesPerSec > 0 ? ` · ${(st.speedBytesPerSec / (1024 * 1024)).toFixed(2)} MB/s` : "";
          const sizeText = st.totalBytes > 0
            ? `${formatBytes(st.downloadedBytes || 0)} / ${formatBytes(st.totalBytes)}`
            : (st.downloadedBytes > 0 ? formatBytes(st.downloadedBytes) : "");
          if (el.updateProgressText) {
            el.updateProgressText.textContent = `${st.message || "正在更新…"}${sizeText ? ` · ${sizeText}` : ""}${speedText}`;
          }
        }
      }
    }

    if (el.updateStatusText) {
      const via = st.latest?.checkedVia ? `（经 ${st.latest.checkedVia.replace(/\/$/, "")}）` : "";
      el.updateStatusText.textContent = st.message ? `${st.message}${via}` : "等待检查";
    }

    setError(st.error || "");

    if (st.phase === "restarting" && !restartOverlayShown) {
      restartOverlayShown = true;
      stopPolling();
      onBeforeRestart?.();
      if (el.updateDialog?.open) {
        el.updateDialog.close();
      }
      if (el.shutdownOverlay) {
        const h1 = el.shutdownOverlay.querySelector("h1");
        const p = el.shutdownOverlay.querySelector("p");
        if (h1) h1.textContent = `已更新至 ${st.latest?.tagName || "新版本"}，正在重启…`;
        if (p) p.textContent = "旧版本正在安全退出，新版本将自动启动并打开新页面；此标签页可关闭。";
        el.shutdownOverlay.hidden = false;
      }
    }
  }

  function stopPolling() {
    if (pollTimer) {
      clearInterval(pollTimer);
      pollTimer = null;
    }
  }

  function startPolling() {
    stopPolling();
    pollTimer = setInterval(async () => {
      try {
        const resp = await fetch("/api/update/status", { cache: "no-store" });
        if (!resp.ok) return;
        const st = await resp.json();
        renderDialog(st);
        if (!["checking", "waiting_idle", "downloading", "extracting", "replacing"].includes(st.phase)) {
          stopPolling();
        }
      } catch (_) {
        // 服务正在重启时连接断开属正常现象
      }
    }, 500);
  }

  async function refreshStatus() {
    try {
      const resp = await fetch("/api/update/status", { cache: "no-store" });
      if (resp.ok) {
        const st = await resp.json();
        renderDialog(st);
        if (["waiting_idle", "downloading", "extracting", "replacing"].includes(st.phase)) {
          startPolling();
        }
        return st;
      }
    } catch (_) {
      // 忽略瞬时状态读取异常
    }
    return latestStatus;
  }

  async function checkNow({ silent = false } = {}) {
    if (silent) {
      // 智能静默检查：页面隐藏、已有新版本提示、正在更新或本地忙碌时跳过，避免打扰
      if (document.hidden) return;
      if (latestStatus && ["waiting_idle", "downloading", "extracting", "replacing", "restarting"].includes(latestStatus.phase)) {
        return;
      }
      if (currentBusyReason(latestStatus)) {
        return;
      }
      lastAutoCheckAt = Date.now();
    }

    const proxy = (el.updateProxyInput?.value ?? readStoredProxy()).trim();
    if (!silent) {
      setError("");
      if (el.updateCheckBtn) {
        el.updateCheckBtn.disabled = true;
        el.updateCheckBtn.textContent = "检查中…";
      }
    }
    try {
      const resp = await fetch("/api/update/check", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ proxy })
      });
      const data = await resp.json().catch(() => ({}));
      if (data && typeof data === "object" && "currentVersion" in data) {
        renderDialog(data);
      }
      if (!resp.ok && !silent) {
        setError(data.error || `检查更新失败 (${resp.status})`);
      }
    } catch (err) {
      if (!silent) {
        setError(err.message || "检查更新请求失败");
      }
    } finally {
      if (latestStatus) {
        renderDialog(latestStatus);
      } else if (el.updateCheckBtn) {
        el.updateCheckBtn.disabled = false;
        el.updateCheckBtn.textContent = "重新检查";
      }
    }
  }

  async function applyUpdate({ force = false } = {}) {
    // 前端目录扫描或手动质检弹窗打开时，非强制更新直接提示并阻止误断
    const pageBusy = typeof getPageBusyReason === "function" ? (getPageBusyReason() || "") : "";
    if (pageBusy && !force) {
      setError(`当前页面正忙（${pageBusy}），请等待完成或关闭质检窗口后再更新，或点击「强制立即更新」。`);
      if (latestStatus) renderDialog(latestStatus);
      return;
    }

    const proxy = (el.updateProxyInput?.value ?? readStoredProxy()).trim();
    writeStoredProxy(proxy);
    setError("");
    if (el.updateApplyBtn) {
      el.updateApplyBtn.disabled = true;
      el.updateApplyBtn.textContent = "正在启动更新…";
    }
    try {
      const resp = await fetch("/api/update/apply", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ proxy, force })
      });
      const data = await resp.json().catch(() => ({}));
      if (!resp.ok) {
        setError(data.error || `启动更新失败 (${resp.status})`);
        if (latestStatus) renderDialog(latestStatus);
        return;
      }
      renderDialog(data);
      startPolling();
    } catch (err) {
      setError(err.message || "触发更新失败");
      if (latestStatus) renderDialog(latestStatus);
    }
  }

  async function cancelWaiting() {
    setError("");
    try {
      const resp = await fetch("/api/update/cancel", { method: "POST" });
      const data = await resp.json().catch(() => ({}));
      if (resp.ok && data && typeof data === "object") {
        stopPolling();
        renderDialog(data);
      }
    } catch (err) {
      setError(err.message || "取消等待失败");
    }
  }

  function bindEvents() {
    if (el.updateProxyInput) {
      el.updateProxyInput.value = readStoredProxy();
      el.updateProxyInput.addEventListener("change", () => {
        writeStoredProxy(el.updateProxyInput.value.trim());
      });
    }

    el.updateProxyPresets?.addEventListener("click", (evt) => {
      const btn = evt.target.closest("[data-update-proxy]");
      if (!btn || !el.updateProxyInput) return;
      const val = btn.dataset.updateProxy || "";
      el.updateProxyInput.value = val;
      writeStoredProxy(val);
    });

    el.updateBtn?.addEventListener("click", async () => {
      if (el.updateProxyInput) {
        el.updateProxyInput.value = readStoredProxy();
      }
      await refreshStatus();
      if (!el.updateDialog?.open) {
        el.updateDialog?.showModal();
      }
      if (!latestStatus?.latest && latestStatus?.phase !== "checking") {
        void checkNow();
      }
    });

    el.updateCheckBtn?.addEventListener("click", () => {
      writeStoredProxy((el.updateProxyInput?.value || "").trim());
      void checkNow();
    });

    el.updateApplyBtn?.addEventListener("click", () => {
      void applyUpdate({ force: false });
    });

    el.updateForceApplyBtn?.addEventListener("click", () => {
      void applyUpdate({ force: true });
    });

    el.updateCancelWaitBtn?.addEventListener("click", () => {
      void cancelWaiting();
    });

    document.addEventListener("visibilitychange", () => {
      if (document.hidden) return;
      if (Date.now() - lastAutoCheckAt >= AUTO_CHECK_INTERVAL_MS) {
        void checkNow({ silent: true });
      }
    });

    window.addEventListener("beforeunload", () => {
      stopPolling();
      if (autoCheckTimer) {
        clearInterval(autoCheckTimer);
        autoCheckTimer = null;
      }
    });
  }

  async function init() {
    bindEvents();
    await refreshStatus();
    // 延迟 5 秒且空闲时再做首次静默检查，避免抢占冷启动资源
    setTimeout(() => {
      void checkNow({ silent: true });
    }, INITIAL_CHECK_DELAY_MS);
    // 长时间驻留页面时，每 30 分钟在空闲窗口自动静默巡检一次
    autoCheckTimer = setInterval(() => {
      void checkNow({ silent: true });
    }, AUTO_CHECK_INTERVAL_MS);
  }

  return {
    init,
    checkNow
  };
}
