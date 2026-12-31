/**
 * 网盘上传控制器（全自动模式）：
 * - 已移除手动本地源目录、云端目的目录与创建任务界面；
 * - 由「数据上传」扫描自动分配已上传数据至此，并通过 SHA-256 / MD5 哈希识别重复上传；
 * - 数据上传结束后自动开始上传至「网盘设置」弹框中选定的云端目标路径。
 */

import { formatETA, formatFinishClock } from "./core/format.js";
import { createNetdiskSettingsController } from "./netdisk-settings.js";
import { createUploadLogPanel } from "./upload-log.js";

const ASSIGNED_STATUS_META = {
  pending: { label: "待上传网盘", cls: "" },
  hashing: { label: "计算哈希…", cls: "nd-badge-run" },
  uploading: { label: "上传网盘中", cls: "nd-badge-run" },
  uploaded: { label: "已上传网盘", cls: "nd-badge-ok" },
  duplicate: { label: "哈希重复跳过", cls: "nd-badge-dup" },
  error: { label: "异常", cls: "nd-badge-err" }
};

async function apiJSON(url, opts = {}) {
  const resp = await fetch(url, {
    cache: "no-store",
    headers: { "Content-Type": "application/json", ...(opts.headers || {}) },
    ...opts
  });
  const data = await resp.json().catch(() => ({}));
  if (!resp.ok) {
    throw new Error(data.error || `请求失败 (${resp.status})`);
  }
  return data;
}

function formatUnixTime(ts) {
  if (!ts) return "-";
  const d = new Date(ts * 1000);
  const pad = (v) => String(v).padStart(2, "0");
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}`;
}

export function createNetdiskController({
  state,
  el,
  formatBytes,
  onConfigSynced
}) {
  let evtSource = null;
  let latestSnapshot = null;
  let config = null;
  let activeSubView = "progress"; // progress | records
  let assignedFilter = "all"; // all | pending | uploading | uploaded | duplicate | error
  let assignedKeyword = "";
  let noticeTimer = null;

  const settingsCtrl = createNetdiskSettingsController({
    dialog: el.netdiskSettingsDialog,
    onConfigChanged: async () => {
      await loadConfig();
      onConfigSynced?.(config);
    },
    onNotice: (msg) => showNotice(msg)
  });

  const logPanel = createUploadLogPanel({
    boxEl: el.ndLogBox,
    countEl: el.ndLogCount,
    copyBtn: el.ndCopyLogBtn,
    clearBtn: el.ndClearLogBtn,
    onClear: () => apiJSON("/api/netdisk/logs/clear", { method: "POST" }),
    onNotice: (msg) => showNotice(msg)
  });

  function showError(msg) {
    if (!el.ndErrorBanner) return;
    el.ndErrorBanner.textContent = msg || "";
    el.ndErrorBanner.hidden = !msg;
  }

  function showNotice(msg) {
    if (!el.ndNoticeBanner) return;
    if (noticeTimer) clearTimeout(noticeTimer);
    el.ndNoticeBanner.textContent = msg || "";
    el.ndNoticeBanner.hidden = !msg;
    if (msg) {
      noticeTimer = setTimeout(() => {
        el.ndNoticeBanner.hidden = true;
      }, 5000);
    }
  }

  function switchSubView(view) {
    activeSubView = view === "records" ? "records" : "progress";
    el.netdiskPanel.querySelectorAll("[data-nd-subview-btn]").forEach((btn) => {
      const active = btn.dataset.ndSubviewBtn === activeSubView;
      btn.classList.toggle("is-active", active);
      btn.setAttribute("aria-selected", String(active));
    });
    if (el.ndViewProgress) el.ndViewProgress.hidden = activeSubView !== "progress";
    if (el.ndViewRecords) el.ndViewRecords.hidden = activeSubView !== "records";
    if (activeSubView === "records") {
      void loadRecords();
    } else if (latestSnapshot) {
      renderProgressView(latestSnapshot);
    }
  }

  async function loadConfig() {
    try {
      const res = await apiJSON("/api/netdisk/config");
      config = res.config || {};
      renderRouteSwitch(config.uploadRouteMode || "auto");
      renderAutoDestButton(config);
    } catch (err) {
      showError(err.message || "读取网盘配置失败");
    }
  }

  function renderAutoDestButton(cfg) {
    if (!el.ndAutoDestQuickBtn) return;
    const hasDest = Boolean(cfg?.autoDestPath) || Number(cfg?.autoDestFileId || 0) > 0;
    if (!hasDest) {
      el.ndAutoDestQuickBtn.textContent = "目标路径：尚未设置（点此配置）";
      el.ndAutoDestQuickBtn.style.color = "var(--warn-text)";
      return;
    }
    const sp = cfg.autoDestSpace === "org" ? "部门" : (cfg.autoDestSpace === "group" ? "群组" : (cfg.autoDestSpace === "shared" ? "共享" : "个人"));
    const label = `[${sp}] ${cfg.autoDestPath || `#${cfg.autoDestFileId}`}`;
    el.ndAutoDestQuickBtn.textContent = `目标路径：${label}`;
    el.ndAutoDestQuickBtn.style.color = "var(--primary)";
  }

  function renderRouteSwitch(mode) {
    const norm = mode === "public" ? "public" : (mode === "hosts" ? "hosts" : "auto");
    el.ndRouteSwitch?.querySelectorAll("[data-nd-route]").forEach((btn) => {
      btn.classList.toggle("is-active", btn.dataset.ndRoute === norm);
    });
  }

  function connectSSE() {
    if (evtSource) return;
    evtSource = new EventSource("/api/netdisk/events");
    evtSource.addEventListener("snapshot", (evt) => {
      try {
        applySnapshot(JSON.parse(evt.data));
      } catch (_) {}
    });
    evtSource.addEventListener("log", (evt) => {
      try {
        logPanel.applyEvent(JSON.parse(evt.data));
      } catch (_) {}
    });
    evtSource.onerror = () => {
      // 浏览器 EventSource 自动重连
    };
  }

  function applySnapshot(snap) {
    latestSnapshot = snap;
    settingsCtrl.updateSnapshot(snap);

    el.ndDaemonPill.className = "netdisk-status-pill";
    if (snap.daemonReachable) {
      el.ndDaemonPill.classList.add("is-ok");
      el.ndDaemonPill.innerHTML = `<span class="nd-dot"></span><span>守护进程在线</span>`;
    } else {
      el.ndDaemonPill.classList.add("is-err");
      el.ndDaemonPill.innerHTML = `<span class="nd-dot"></span><span>守护进程离线</span>`;
    }

    el.ndAuthPill.className = "netdisk-status-pill";
    el.ndSettingsDot.className = "nd-settings-dot";
    if (snap.daemonReachable && snap.daemonInitialized) {
      el.ndAuthPill.classList.add("is-ok");
      el.ndAuthPill.innerHTML = `<span class="nd-dot"></span><span>网盘已登录</span>`;
      el.ndSettingsDot.classList.add("is-ready");
      el.ndAccountMeta.textContent = snap.activeAccount
        ? `${snap.activeAccount}${snap.activeEndpoint ? ` · ${snap.activeEndpoint}` : ""}`
        : (snap.activeEndpoint || "会话已就绪");
    } else if (snap.daemonReachable) {
      el.ndAuthPill.classList.add("is-warn");
      el.ndAuthPill.innerHTML = `<span class="nd-dot"></span><span>待登录网盘</span>`;
      el.ndSettingsDot.classList.add("is-warn");
      el.ndAccountMeta.textContent = "点击右侧「网盘设置」完成账号登录";
    } else {
      el.ndAuthPill.innerHTML = `<span class="nd-dot"></span><span>网盘未连接</span>`;
      el.ndAccountMeta.textContent = snap.process?.lastError || "未检测到运行中的 file-sync 守护进程，可在「网盘设置」中启动";
    }

    if (snap.autoDestLabel && el.ndAutoDestQuickBtn) {
      el.ndAutoDestQuickBtn.textContent = `目标路径：${snap.autoDestLabel}`;
      el.ndAutoDestQuickBtn.style.color = "var(--primary)";
    }

    const cfgMode = snap.uploadRouteMode || config?.uploadRouteMode || "auto";
    renderRouteSwitch(cfgMode, snap.intranetLease);

    const assignedSum = snap.assignedSummary || {};
    const activeCount = (snap.summary?.transferringCount || 0) + (assignedSum.pending || 0) + (assignedSum.uploading || 0);
    state.netdiskActiveCount = snap.summary?.transferringCount || 0;
    if (el.netdiskActiveBadge) {
      el.netdiskActiveBadge.textContent = String(activeCount);
      el.netdiskActiveBadge.hidden = activeCount <= 0;
    }

    renderStatusRow(snap);
    if (activeSubView === "progress") {
      renderProgressView(snap);
    }
  }

  function renderStatusRow(snap) {
    if (!snap) return;
    const sum = snap.summary || {};
    const aSum = snap.assignedSummary || {};
    const folders = snap.folders || [];
    const upSpeed = Number(sum.totalUploadSpeed || 0);
    const totalBytes = Number(sum.totalBytes || 0);
    const doneBytes = Number(sum.totalFinishedBytes || 0);
    const remainBytes = Number(sum.remainBytes || 0);
    const pct = totalBytes > 0
      ? Math.min(100, Math.max(0, Number(sum.overallPercent || 0)))
      : (aSum.total > 0 && (aSum.pending || 0) === 0 && (aSum.uploading || 0) === 0 && ((aSum.uploaded || 0) + (aSum.duplicate || 0)) > 0 ? 100 : 0);

    const isFolderStopped = (f) => Boolean(f.StoppedBy) || String(f.FolderStatus || "").toLowerCase() === "stopped";
    const isFolderActive = (f) => !isFolderStopped(f) && (
      Boolean(f.IsTransferring) ||
      f.FolderStatus === "transferring" ||
      f.FolderStatus === "scanning" ||
      Number(f.UploadSpeed || 0) > 0
    );
    const hasStoppedFolder = folders.some(isFolderStopped);
    const hasActiveFolder = folders.some(isFolderActive);
    const assignedItems = snap.assignedItems || [];
    const activeAssignedUploading = assignedItems.filter((it) => it.status === "uploading" && it.transferStage !== "paused").length;
    const isTransferring = hasActiveFolder || upSpeed > 0 || (folders.length === 0 && activeAssignedUploading > 0);
    const isDone = !isTransferring && !hasStoppedFolder && pct >= 100 && (folders.length > 0 || (aSum.uploaded || 0) > 0 || (aSum.duplicate || 0) > 0);
    const isPaused = !isTransferring && hasStoppedFolder && !isDone;

    // 优先采用后端 30 秒平滑速率估算的预计剩余秒数与完成时刻（与「数据上传」保持一致）
    const rawEtaSec = Number(sum.etaSeconds || 0);
    const etaSec = isTransferring && !isPaused
      ? (rawEtaSec > 0 ? rawEtaSec : (upSpeed > 0 && remainBytes > 0 ? remainBytes / upSpeed : 0))
      : 0;
    const etaFinishMs = etaSec > 0
      ? (Number(sum.etaFinishUnixMs || 0) > 0 ? Number(sum.etaFinishUnixMs) : Date.now() + etaSec * 1000)
      : 0;
    const etaText = formatETA(etaSec);
    const finishClock = etaSec > 0 ? formatFinishClock(etaFinishMs) : "";

    let boxState = "is-idle";
    let labelText = "等待任务";
    let labelTitle = "";
    if (isPaused) {
      boxState = "is-paused";
      labelText = "已暂停（保留续传断点）";
    } else if (isTransferring && etaText !== "-") {
      boxState = "is-active";
      const baseEta = finishClock ? `剩余约 ${etaText} · 预计 ${finishClock} 完成` : `剩余约 ${etaText}`;
      labelText = snap.stallWarning ? `${baseEta}（另有目录停滞，详见日志）` : baseEta;
      labelTitle = remainBytes > 0 ? `剩余待传 ${formatBytes(remainBytes)}` : "";
    } else if (snap.stallWarning && !isPaused) {
      boxState = "is-paused";
      labelText = "上传疑似卡住（详见下方 WS 日志）";
      labelTitle = snap.stallWarning;
    } else if (isTransferring) {
      boxState = "is-active";
      labelText = "正在上传网盘 · 正在估算剩余时间…";
    } else if (isDone) {
      boxState = "is-done";
      labelText = "网盘传输已全部完成";
    } else if ((aSum.pending || 0) > 0) {
      labelText = `待上传 ${aSum.pending} 条数据`;
    }

    if (el.ndProgressBox) {
      el.ndProgressBox.className = `upload-progress-box ${boxState}`;
    }
    if (el.ndProgressLabel) {
      el.ndProgressLabel.textContent = labelText;
      el.ndProgressLabel.title = labelTitle;
    }
    if (el.ndProgressStats) {
      el.ndProgressStats.textContent = `${pct.toFixed(1)}% · ${formatBytes(doneBytes)} / ${formatBytes(totalBytes)}`;
    }
    if (el.ndTotalProgress) {
      el.ndTotalProgress.value = pct / 100;
    }
    if (el.ndQueueDetail) {
      el.ndQueueDetail.textContent = `活跃目录 ${sum.activeFolders || 0} / ${sum.totalFolders || 0} · 待传文件 ${sum.uploadRemainFiles || 0}`;
    }
    if (el.ndRouteDetail) {
      const cfgMode = snap.uploadRouteMode || config?.uploadRouteMode || "auto";
      const effMode = snap.effectiveRouteMode || (cfgMode === "public" ? "public" : "hosts");
      const lease = snap.intranetLease || {};
      let routeText = effMode === "hosts" ? "内网 1G" : "公网 2G";
      if (cfgMode === "hosts") {
        routeText = "内网 1G（手动固定）";
      } else if (cfgMode === "public") {
        routeText = "公网 2G（手动固定）";
      } else if (effMode === "hosts" && lease.enabled && lease.heldBySelf) {
        routeText = lease.pgOnline === false ? "内网 1G（宽限保活 · PG 较慢）" : "内网 1G（上传中 · 本机占用）";
      } else if (lease.fallbackPublic) {
        if (!lease.pgOnline) {
          routeText = "公网 2G（PG 离线自动走公网）";
        } else {
          const holder = lease.holderHostname || lease.holderLocalIp || "其他机器";
          routeText = `公网 2G（1G 内网正由 ${holder} 跑满）`;
        }
      } else if (cfgMode === "auto" && lease.enabled && !lease.heldBySelf) {
        if (lease.holderHostname || lease.holderLocalIp) {
          const holder = lease.holderHostname || lease.holderLocalIp;
          routeText = `自动分流待命（1G 内网正由 ${holder} 使用）`;
        } else {
          routeText = "自动分流待命（1G 内网空闲 · 其余走 2G 公网）";
        }
      }
      el.ndRouteDetail.textContent = `线路: ${routeText}`;
      el.ndRouteDetail.title = lease.message || el.ndRouteDetail.textContent;
    }

    // 右侧 5 列紧凑 KPI 卡（与「数据上传」完全一致）
    if (el.ndKpiAssignedTotal) el.ndKpiAssignedTotal.textContent = `${aSum.total || 0} 条`;
    if (el.ndKpiAssignedSub) el.ndKpiAssignedSub.textContent = `总计 ${formatBytes(aSum.totalBytes || 0)}`;

    if (el.ndKpiUploadedCount) el.ndKpiUploadedCount.textContent = `${aSum.uploaded || 0} 条`;
    if (el.ndKpiUploadedSub) el.ndKpiUploadedSub.textContent = `已传 ${formatBytes(doneBytes)}`;

    const pendingTotal = (aSum.pending || 0) + (aSum.hashing || 0);
    if (el.ndKpiPendingCount) el.ndKpiPendingCount.textContent = `${pendingTotal} 条`;
    if (el.ndKpiPendingSub) el.ndKpiPendingSub.textContent = `上传中 ${aSum.uploading || 0} · 异常 ${aSum.error || 0}`;

    const speedMB = upSpeed / (1024 * 1024);
    const speedMbps = (upSpeed * 8) / 1e6;
    if (el.ndKpiUpSpeed) el.ndKpiUpSpeed.textContent = `${speedMB.toFixed(2)} MB/s`;
    if (el.ndKpiUpRemain) {
      el.ndKpiUpRemain.textContent = `${speedMbps.toFixed(1)} Mbps · 剩余 ${etaText}`;
      el.ndKpiUpRemain.title = finishClock ? `预计 ${finishClock} 完成` : "";
    }

    if (el.ndKpiDedupCount) el.ndKpiDedupCount.textContent = `${aSum.duplicate || 0} 条`;
    if (el.ndKpiDedupSub) el.ndKpiDedupSub.textContent = `节省 ${formatBytes(aSum.duplicateBytes || 0)} · 哈希库 ${snap.hashCacheCount || 0}`;

    // 顶栏暂停/继续按钮状态同步（排除已暂停的 uploading 条目，避免暂停后按钮锁死在「暂停上传」）
    if (el.ndPauseResumeBtn) {
      const hasFolders = folders.length > 0;
      const canPause = hasActiveFolder || upSpeed > 0;
      const canResume = !canPause && hasStoppedFolder;
      el.ndPauseResumeBtn.hidden = !hasFolders || (!canPause && !canResume);
      if (canResume) {
        el.ndPauseResumeBtn.dataset.ndPauseAction = "resume";
        el.ndPauseResumeBtn.textContent = "继续上传";
      } else {
        el.ndPauseResumeBtn.dataset.ndPauseAction = "pause";
        el.ndPauseResumeBtn.textContent = "暂停上传";
      }
    }
  }

  function renderProgressView(snap) {
    if (!snap) return;
    const aSum = snap.assignedSummary || {};

    // 自动分配队列状态计数与明细表
    el.ndAfAll.textContent = String(aSum.total || 0);
    el.ndAfPending.textContent = String((aSum.pending || 0) + (aSum.hashing || 0));
    el.ndAfUploading.textContent = String(aSum.uploading || 0);
    el.ndAfUploaded.textContent = String(aSum.uploaded || 0);
    el.ndAfDup.textContent = String(aSum.duplicate || 0);
    el.ndAfErr.textContent = String(aSum.error || 0);

    renderAssignedTable(snap.assignedItems || []);
  }

  function renderAssignedTable(items) {
    const tbody = el.ndAssignedBody;
    if (!tbody) return;
    const kw = assignedKeyword.trim().toLowerCase();
    const filtered = items.filter((it) => {
      if (assignedFilter !== "all") {
        if (assignedFilter === "pending") {
          if (it.status !== "pending" && it.status !== "hashing") return false;
        } else if (it.status !== assignedFilter) {
          return false;
        }
      }
      if (kw) {
        const hay = `${it.id || ""} ${it.taskDir || ""} ${it.episodeId || ""} ${it.fileName || ""} ${it.contentSha256 || ""} ${it.contentMd5 || ""} ${it.dedupReason || ""} ${it.message || ""}`.toLowerCase();
        if (!hay.includes(kw)) return false;
      }
      return true;
    });

    // 与「数据上传」一致：正在上传/校验中的活跃条目稳定置顶
    if ((assignedFilter === "all" || assignedFilter === "uploading") && filtered.length > 1) {
      const activeSpeedRows = [];
      const uploadingQueuedRows = [];
      const otherRows = [];
      for (const it of filtered) {
        if (it.status === "uploading" && ((it.speedBytesPerSecond || 0) > 0 || it.transferStage === "uploading" || it.transferStage === "hashing")) {
          activeSpeedRows.push(it);
        } else if (it.status === "uploading" || it.status === "hashing") {
          uploadingQueuedRows.push(it);
        } else {
          otherRows.push(it);
        }
      }
      if (activeSpeedRows.length + uploadingQueuedRows.length > 0) {
        filtered.length = 0;
        filtered.push(...activeSpeedRows, ...uploadingQueuedRows, ...otherRows);
      }
    }

    if (el.ndAssignedHeading) {
      el.ndAssignedHeading.textContent = `数据列表（显示 ${filtered.length} / 共 ${items.length} 条）`;
    }

    tbody.replaceChildren();
    if (!filtered.length) {
      const tip = items.length === 0
        ? "在「数据上传」扫描目录后，已上传 OSS 的条目将自动分配至此；OSS 上传结束后自动开始上传至网盘设定路径。"
        : "当前筛选条件下暂无条目。";
      tbody.innerHTML = `<tr><td colspan="3" style="text-align:center;color:var(--text-muted);padding:0.9rem;">${tip}</td></tr>`;
      return;
    }

    const frag = document.createDocumentFragment();
    for (const it of filtered) {
      const tr = document.createElement("tr");
      const statusHtml = buildAssignedStatusHTML(it);

      tr.innerHTML = `
        <td class="upload-col-id" title="${escapeHtml(it.directory)}">
          <div class="upload-ep-id-row">
            <div class="upload-ep-id mono" title="${escapeHtml(it.id || `${it.taskDir}/${it.episodeId}`)}">${escapeHtml(it.id || `${it.taskDir}/${it.episodeId}`)}</div>
          </div>
          <div class="upload-row-sub upload-ep-file mono" title="${escapeHtml(it.fileName || "")}">${escapeHtml(it.fileName || "-")}</div>
        </td>
        <td class="mono tabular upload-col-num">${formatBytes(it.fileSize || 0)}</td>
        <td class="upload-col-status">${statusHtml}</td>
      `;
      frag.appendChild(tr);
    }
    tbody.appendChild(frag);
  }

  function buildAssignedStatusHTML(it) {
    if (it.status === "uploaded") {
      return `<div class="upload-row-status"><div class="upload-row-status-head"><span class="badge badge-ok">已上传</span></div></div>`;
    }
    if (it.status === "duplicate") {
      const reason = it.dedupReason || "哈希命中，跳过重复上传";
      return `
        <div class="upload-row-status">
          <div class="upload-row-status-head"><span class="badge nd-badge-dup">重复跳过</span></div>
          <div class="upload-row-sub">${escapeHtml(reason)}</div>
        </div>
      `;
    }
    if (it.status === "error") {
      return `
        <div class="upload-row-status">
          <div class="upload-row-status-head"><span class="badge badge-err">上传异常</span></div>
          <div class="upload-row-err">${escapeHtml(it.message || "网盘上传失败")}</div>
        </div>
      `;
    }
    if (it.status === "uploading" || it.status === "hashing") {
      const stage = it.transferStage || (it.status === "hashing" ? "hashing" : "queued");
      const isPaused = stage === "paused";
      const isActiveTransfer = stage === "uploading" || stage === "hashing" || (it.speedBytesPerSecond || 0) > 0 || (it.progress || 0) > 0;
      const badgeTone = isPaused ? "badge-warn" : (isActiveTransfer ? "badge-info" : "badge-warn");
      const badgeText = isPaused
        ? "已暂停"
        : (stage === "hashing" ? "正在校验" : (stage === "uploading" || (it.speedBytesPerSecond || 0) > 0 ? "正在上传" : (stage === "scanning" ? "扫描目录" : "排队上传")));

      if (isActiveTransfer && !isPaused) {
        const pctNum = Math.min(100, Math.max(0, Number(it.progress || 0)));
        const spdBps = Number(it.speedBytesPerSecond || 0);
        const spdText = spdBps > 0 ? ` · ${(spdBps / (1024 * 1024)).toFixed(2)} MB/s` : "";
        const curFile = it.currentFile ? `<div class="upload-row-sub upload-ep-file mono" title="${escapeHtml(it.currentFile)}">${escapeHtml(it.currentFile)}</div>` : "";
        return `
          <div class="upload-row-status">
            <div class="upload-row-status-head">
              <span class="badge ${badgeTone}">${badgeText}</span>
              <span class="mono tabular upload-row-metric">${pctNum.toFixed(1)}%${spdText}</span>
            </div>
            <div class="upload-row-progress">
              <div class="upload-row-progress-fill" style="transform:scaleX(${(pctNum / 100).toFixed(4)})"></div>
            </div>
            ${curFile}
          </div>
        `;
      }
      return `
        <div class="upload-row-status">
          <div class="upload-row-status-head"><span class="badge ${badgeTone}">${badgeText}</span></div>
          ${it.message ? `<div class="upload-row-sub">${escapeHtml(it.message)}</div>` : ""}
        </div>
      `;
    }
    return `<span class="upload-row-sub">等待上传</span>`;
  }

  async function loadRecords() {
    try {
      const q = new URLSearchParams({
        taskType: el.ndRecFilterType?.value || "all",
        status: el.ndRecFilterStatus?.value || "all",
        q: el.ndRecFilterKeyword?.value.trim() || "",
        limit: "100"
      });
      const res = await apiJSON(`/api/netdisk/records/tasks?${q.toString()}`);
      const items = res.items || [];
      el.ndRecTotalLabel.textContent = `共 ${res.total || 0} 条记录`;
      el.ndRecordsBody.replaceChildren();
      if (!items.length) {
        el.ndRecordsBody.innerHTML = `<tr><td colspan="6" style="text-align:center;color:var(--text-muted);padding:0.9rem;">暂无网盘上传历史记录</td></tr>`;
        return;
      }
      const frag = document.createDocumentFragment();
      for (const it of items) {
        const tr = document.createElement("tr");
        tr.innerHTML = `
          <td class="tabular">${it.id}</td>
          <td><span class="badge">${escapeHtml(it.taskType)}</span></td>
          <td class="mono" title="${escapeHtml(it.sourcePath)} → ${escapeHtml(it.destPath)}">${escapeHtml(it.sourcePath)} → ${escapeHtml(it.destPath)}</td>
          <td>${escapeHtml(it.status)} (${it.progress || 0}%)</td>
          <td class="tabular mono">${formatUnixTime(it.updatedAt)}</td>
          <td><button type="button" class="btn btn-ghost btn-sm" data-nd-rec-del="${it.id}">删除</button></td>
        `;
        frag.appendChild(tr);
      }
      el.ndRecordsBody.appendChild(frag);
    } catch (err) {
      showError(err.message || "查询网盘历史记录失败");
    }
  }

  function bindEvents() {
    el.netdiskPanel.querySelectorAll("[data-nd-subview-btn]").forEach((btn) => {
      btn.addEventListener("click", () => switchSubView(btn.dataset.ndSubviewBtn));
    });

    el.ndOpenSettingsBtn?.addEventListener("click", () => {
      void settingsCtrl.open("account", latestSnapshot);
    });

    el.ndAutoDestQuickBtn?.addEventListener("click", () => {
      void settingsCtrl.open("transfer", latestSnapshot);
    });

    el.ndRouteSwitch?.addEventListener("click", async (evt) => {
      const btn = evt.target.closest("[data-nd-route]");
      if (!btn) return;
      try {
        const res = await apiJSON("/api/netdisk/settings/upload-route", {
          method: "POST",
          body: JSON.stringify({ mode: btn.dataset.ndRoute })
        });
        if (res.config) {
          config = res.config;
        } else if (config) {
          config.uploadRouteMode = res.mode || btn.dataset.ndRoute;
        }
        renderRouteSwitch(res.mode || "auto", res.intranetLease);
        if (latestSnapshot) {
          latestSnapshot = {
            ...latestSnapshot,
            uploadRouteMode: res.mode || latestSnapshot.uploadRouteMode,
            effectiveRouteMode: res.effectiveMode || latestSnapshot.effectiveRouteMode,
            intranetLease: res.intranetLease || latestSnapshot.intranetLease
          };
          renderStatusRow(latestSnapshot);
        }
        showNotice(res.message || "上传线路已切换");
      } catch (err) {
        showError(err.message || "切换上传线路失败");
      }
    });

    // 立即将待传数据交给 file-sync 上传（不预读盘算哈希，直接开传）
    el.ndStartAssignedBtn?.addEventListener("click", async () => {
      el.ndStartAssignedBtn.disabled = true;
      showError("");
      showNotice("正在提交至网盘守护进程并开始上传…");
      try {
        const res = await apiJSON("/api/netdisk/assigned/start", { method: "POST" });
        const r = res.result || {};
        if (res.ok) {
          showNotice(r.message || "网盘上传已开始");
        } else {
          showError(res.error || r.message || "启动网盘上传失败");
          if (r.needOpenSettings) {
            void settingsCtrl.open(r.status === "need_login" ? "account" : "transfer", latestSnapshot);
          }
        }
      } catch (err) {
        showError(err.message || "启动网盘上传失败");
      } finally {
        el.ndStartAssignedBtn.disabled = false;
      }
    });

    // 自动分配队列关键字搜索
    el.ndAssignedKeywordInput?.addEventListener("input", () => {
      assignedKeyword = el.ndAssignedKeywordInput.value || "";
      if (latestSnapshot) {
        renderAssignedTable(latestSnapshot.assignedItems || []);
      }
    });

    // 顶栏一键暂停/恢复网盘上传
    el.ndPauseResumeBtn?.addEventListener("click", async () => {
      const action = el.ndPauseResumeBtn.dataset.ndPauseAction === "resume" ? "resume" : "pause";
      el.ndPauseResumeBtn.disabled = true;
      showError("");
      try {
        await apiJSON(`/api/netdisk/assigned/${action}`, { method: "POST" });
        showNotice(action === "resume" ? "已恢复网盘上传" : "已暂停网盘上传（保留续传断点）");
      } catch (err) {
        showError(err.message || (action === "resume" ? "恢复上传失败" : "暂停上传失败"));
      } finally {
        el.ndPauseResumeBtn.disabled = false;
      }
    });

    // 自动分配队列状态筛选
    el.ndAssignedFilterChips?.addEventListener("click", (evt) => {
      const btn = evt.target.closest("[data-nd-af]");
      if (!btn) return;
      assignedFilter = btn.dataset.ndAf;
      el.ndAssignedFilterChips.querySelectorAll("[data-nd-af]").forEach((b) => {
        b.classList.toggle("is-active", b.dataset.ndAf === assignedFilter);
      });
      if (latestSnapshot) {
        renderAssignedTable(latestSnapshot.assignedItems || []);
      }
    });

    // 历史记录交互
    el.ndRecRefreshBtn?.addEventListener("click", () => void loadRecords());
    el.ndRecFilterType?.addEventListener("change", () => void loadRecords());
    el.ndRecFilterStatus?.addEventListener("change", () => void loadRecords());
    el.ndRecFilterKeyword?.addEventListener("keydown", (evt) => {
      if (evt.key === "Enter") void loadRecords();
    });
    el.ndRecExportBtn?.addEventListener("click", () => {
      const q = new URLSearchParams({
        taskType: el.ndRecFilterType?.value || "all",
        status: el.ndRecFilterStatus?.value || "all",
        q: el.ndRecFilterKeyword?.value.trim() || ""
      });
      window.location.href = `/api/netdisk/records/tasks/export?${q.toString()}`;
    });
    el.ndRecClearAllBtn?.addEventListener("click", async () => {
      if (!window.confirm("确认清空全部网盘上传历史记录？")) return;
      try {
        await apiJSON("/api/netdisk/records/tasks?id=0", { method: "DELETE" });
        void loadRecords();
        showNotice("已清空网盘历史记录");
      } catch (err) {
        showError(err.message);
      }
    });
    el.ndRecordsBody?.addEventListener("click", async (evt) => {
      const delBtn = evt.target.closest("[data-nd-rec-del]");
      if (!delBtn) return;
      try {
        await apiJSON(`/api/netdisk/records/tasks?id=${encodeURIComponent(delBtn.dataset.ndRecDel)}`, { method: "DELETE" });
        void loadRecords();
      } catch (err) {
        showError(err.message);
      }
    });
  }

  return {
    async init() {
      logPanel.bind();
      bindEvents();
      switchSubView("progress");
      connectSSE();
      await loadConfig();
      try {
        const snap = await apiJSON("/api/netdisk/snapshot");
        applySnapshot(snap);
      } catch (_) {}
    },
    closeEvents() {
      if (evtSource) {
        evtSource.close();
        evtSource = null;
      }
      logPanel.destroy();
    },
    openSettings(pane = "account") {
      return settingsCtrl.open(pane, latestSnapshot);
    },
    switchSubView(view = "progress", noticeMsg = "") {
      switchSubView(view);
      if (noticeMsg) {
        showNotice(noticeMsg);
      }
    }
  };
}

function escapeHtml(s) {
  return String(s || "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}
