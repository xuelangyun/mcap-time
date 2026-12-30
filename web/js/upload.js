import { createTableCell, createPlainHeaderCell } from "./core/dom.js";
import { createUploadLogPanel } from "./upload-log.js";
import { createUploadQCController } from "./upload-qc.js";

const PUBLIC_ENDPOINT = "oss-cn-beijing.aliyuncs.com";
const INTERNAL_ENDPOINT = "oss-cn-beijing-internal.aliyuncs.com";

const UPLOAD_STATUS_LABELS = {
  queued: "等待上传",
  preparing: "准备上传",
  uploading: "正在上传",
  verifying: "正在校验",
  completed: "已上传",
  paused: "已暂停",
  error: "上传失败",
  cancelled: "已取消"
};

/**
 * 创建独立「数据上传」页签控制器（按需延迟加载）。
 */
export function createUploadController({ state, el, loadDirectory, formatHMS, formatBytes, QC_LABELS, playFileLeftEye, openNetdiskSettings, onNetdiskHandoff }) {
  let bound = false;
  let registerMode = false;
  let liveState = null;
  let filterMode = "all";
  let keyword = "";
  let eventSource = null;
  let reconnectTimer = null;
  let noticeTimer = null;
  let keywordDebounceTimer = null;
  let renderPending = false;
  let progressRenderPending = false;
  let pendingProgressIds = new Set();
  let liveTaskMap = new Map();
  let liveTaskIndexMap = new Map();
  let liveEpisodeIndexMap = new Map();
  let cachedPendingQcCount = 0;
  let cachedQcInspectableCount = 0;
  let retryingFailedBatch = false;
  let supplierKeyCache = "";
  let ossConfigDialogKeyCache = "__init__";
  let rootsListKeyCache = "__init__";
  let taskDirIssuesKeyCache = "__init__";
  let taskDirIssueMap = new Map();
  let confirmedNamingDirs = new Set();
  let pendingNamingConfirmAction = null;
  let taskLookupCache = { loaded: false, loggedIn: false, tasksCount: 0, tasks: [] };
  let taskLookupLoading = false;
  let progressBoxEl = null;
  let pendingSnapshotRender = false;
  let rowCache = new Map();
  let rowInspectStartMap = new Map();
  let renderedOrder = [];
  let tableRenderVersion = 0;
  let scanningRoots = false;

  const UPLOAD_TABLE_BATCH_SIZE = 50;

  async function yieldToMain() {
    if (typeof globalThis.scheduler?.yield === "function") {
      await globalThis.scheduler.yield();
      return;
    }
    await new Promise((resolve) => setTimeout(resolve, 0));
  }

  function setText(node, val) {
    const str = String(val);
    if (node && node.textContent !== str) {
      node.textContent = str;
    }
  }

  const logPanel = createUploadLogPanel({
    boxEl: el.uploadLogBox,
    countEl: el.uploadLogCount,
    copyBtn: el.uploadCopyLogBtn,
    clearBtn: el.uploadClearLogBtn,
    onClear: () => apiJSON("/api/upload/logs/clear", "POST", {}),
    onNotice: (msg) => showNotice(msg),
    maxLines: 300
  });
  let fetchingOssCred = false;

  function isEpisodeReserved(id) {
    const task = liveTaskMap.get(id);
    return Boolean(task && ["queued", "preparing", "uploading", "verifying"].includes(task.status));
  }

  function joinFilePath(dir, fileName) {
    const cleanDir = String(dir || "").replace(/[\\/]+$/, "");
    const sep = cleanDir.includes("\\") ? "\\" : "/";
    return `${cleanDir}${sep}${fileName}`;
  }

  function shouldDeferMainRender() {
    return document.hidden || Boolean(el.uploadQcDialog?.open);
  }

  const qcController = createUploadQCController({
    el,
    apiJSON,
    formatSecHMS,
    QC_LABELS,
    getEpisodes: () => liveState?.library?.episodes || [],
    getTaskDirIssues: () => liveState?.library?.taskDirIssues || [],
    isEpisodeReserved,
    onPatchUpdated: (patch) => applyPatch(patch),
    onStateUpdated: (snap) => applySnapshot(snap),
    onDialogClosed: () => {
      if (pendingSnapshotRender && liveState && !document.hidden) {
        pendingSnapshotRender = false;
        scheduleRender();
      }
    }
  });

  function extractTaskDirFromEpisodeId(id) {
    const clean = String(id || "").replace(/\\/g, "/");
    const slash = clean.indexOf("/");
    return slash >= 0 ? clean.slice(0, slash) : clean;
  }

  function rebuildTaskDirIssueMap(issues) {
    taskDirIssueMap.clear();
    const list = Array.isArray(issues) ? issues : [];
    for (const item of list) {
      if (!item || !item.taskDir) continue;
      if (!taskDirIssueMap.has(item.taskDir)) {
        taskDirIssueMap.set(item.taskDir, item);
      }
    }
    for (const dir of Array.from(confirmedNamingDirs)) {
      if (!taskDirIssueMap.has(dir)) {
        confirmedNamingDirs.delete(dir);
      }
    }
  }

  function normalizeLookupKey(text) {
    const s = String(text ?? "").trim();
    const n = typeof s.normalize === "function" ? s.normalize("NFKC") : s;
    return n.toLowerCase().replace(/[\s_-]+/g, "");
  }

  function setTaskLookupError(msg) {
    if (!el.uploadTaskLookupError) return;
    el.uploadTaskLookupError.textContent = msg || "";
    el.uploadTaskLookupError.hidden = !msg;
  }

  function renderTaskLookupList() {
    if (!el.uploadTaskLookupList) return;
    const rawQuery = String(el.uploadTaskLookupInput?.value || "").trim();
    const tokens = rawQuery.split(/\s+/).filter(Boolean).map(normalizeLookupKey).filter(Boolean);
    const allTasks = Array.isArray(taskLookupCache.tasks) ? taskLookupCache.tasks : [];

    if (taskLookupLoading && !taskLookupCache.loaded) {
      if (el.uploadTaskLookupCount) el.uploadTaskLookupCount.textContent = "正在加载…";
      const p = document.createElement("p");
      p.className = "empty-state";
      p.textContent = "正在加载云端任务清单…";
      el.uploadTaskLookupList.replaceChildren(p);
      return;
    }

    if (!taskLookupCache.loggedIn) {
      if (el.uploadTaskLookupCount) el.uploadTaskLookupCount.textContent = "未登录";
      const p = document.createElement("p");
      p.className = "empty-state";
      p.textContent = "当前尚未登录云端账号，请先在数据上传页登录账号后再按任务编号查询云端任务清单。";
      el.uploadTaskLookupList.replaceChildren(p);
      return;
    }

    const matched = tokens.length === 0
      ? allTasks
      : allTasks.filter((t) => {
        const hay = normalizeLookupKey(`${t.id || ""} ${t.name || ""} ${t.sceneName || ""}`);
        return tokens.every((tok) => hay.includes(tok));
      });

    if (el.uploadTaskLookupCount) {
      el.uploadTaskLookupCount.textContent = rawQuery
        ? `匹配 ${matched.length} / ${allTasks.length} 项`
        : `共 ${allTasks.length} 项`;
    }

    if (matched.length === 0) {
      const p = document.createElement("p");
      p.className = "empty-state";
      p.textContent = allTasks.length === 0
        ? "云端任务清单为空，请点击「刷新清单」或联系管理员上传任务清单。"
        : `未找到与「${rawQuery}」匹配的任务，请检查任务编号或切换关键字。`;
      el.uploadTaskLookupList.replaceChildren(p);
      return;
    }

    const frag = document.createDocumentFragment();
    const limit = 200;
    const shown = matched.slice(0, limit);
    for (const t of shown) {
      const card = document.createElement("article");
      card.className = "upload-task-lookup-card";

      const head = document.createElement("div");
      head.className = "upload-task-lookup-card-head";

      const titleWrap = document.createElement("div");
      titleWrap.className = "upload-task-lookup-card-title";
      const idEl = document.createElement("span");
      idEl.className = "upload-task-lookup-id mono";
      idEl.textContent = t.id || "-";
      const nameEl = document.createElement("span");
      nameEl.className = "upload-task-lookup-name";
      nameEl.textContent = t.name || "（未命名任务）";
      titleWrap.append(idEl, nameEl);

      const copyBtn = document.createElement("button");
      copyBtn.type = "button";
      copyBtn.className = "btn btn-ghost btn-sm";
      copyBtn.dataset.taskCopy = t.id || "";
      copyBtn.textContent = "复制编号";
      head.append(titleWrap, copyBtn);
      card.appendChild(head);

      const metaParts = [];
      if (t.sceneName) metaParts.push(`场景：${t.sceneName}`);
      if (t.suggestedDuration) metaParts.push(`建议时长：${t.suggestedDuration}`);
      if (metaParts.length > 0) {
        const metaRow = document.createElement("div");
        metaRow.className = "upload-task-lookup-meta";
        for (const text of metaParts) {
          const pill = document.createElement("span");
          pill.className = "upload-task-lookup-pill";
          pill.textContent = text;
          metaRow.appendChild(pill);
        }
        card.appendChild(metaRow);
      }

      const instr = document.createElement("p");
      instr.className = t.instruction ? "upload-task-lookup-instr" : "upload-task-lookup-instr is-muted";
      instr.textContent = t.instruction || "云端清单暂未提供此任务的任务指令。";
      card.appendChild(instr);

      if (t.reviewStatus || t.reviewNotes) {
        const rev = document.createElement("div");
        rev.className = "upload-task-lookup-review";
        if (t.reviewStatus) {
          const st = document.createElement("strong");
          st.textContent = `审核：${t.reviewStatus}`;
          rev.appendChild(st);
        }
        if (t.reviewNotes) {
          const note = document.createElement("span");
          note.textContent = t.reviewNotes;
          rev.appendChild(note);
        }
        card.appendChild(rev);
      }

      if (t.id) {
        const ex = document.createElement("div");
        ex.className = "upload-task-lookup-example";
        ex.textContent = "标准目录名示例：";
        const code = document.createElement("code");
        code.className = "mono";
        code.textContent = `${t.id}_site_001_op01`;
        ex.appendChild(code);
        card.appendChild(ex);
      }

      frag.appendChild(card);
    }
    if (matched.length > limit) {
      const more = document.createElement("p");
      more.className = "dialog-hint";
      more.textContent = `当前仅展示前 ${limit} 项，共匹配 ${matched.length} 项；请输入更具体的任务编号缩小范围。`;
      frag.appendChild(more);
    }
    el.uploadTaskLookupList.replaceChildren(frag);
  }

  async function loadTaskLookupList({ refreshCloud = false } = {}) {
    if (taskLookupLoading) return;
    taskLookupLoading = true;
    setTaskLookupError("");
    renderTaskLookupList();
    try {
      if (refreshCloud && liveState?.cloud?.loggedIn) {
        const snap = await apiJSON("/api/upload/auth/refresh", "POST", {});
        applySnapshot(snap);
      }
      const data = await apiJSON("/api/upload/tasks?all=1", "GET");
      taskLookupCache = {
        loaded: true,
        loggedIn: Boolean(data?.loggedIn),
        tasksCount: Number(data?.tasksCount) || 0,
        tasks: Array.isArray(data?.tasks) ? data.tasks : []
      };
    } catch (err) {
      setTaskLookupError(err?.message || "加载云端任务清单失败");
    } finally {
      taskLookupLoading = false;
      renderTaskLookupList();
    }
  }

  function openNamingImpactConfirm(issues, summaryText, onContinue) {
    if (!el.uploadQcNamingDialog || !Array.isArray(issues) || issues.length === 0) {
      onContinue?.();
      return;
    }
    pendingNamingConfirmAction = typeof onContinue === "function" ? onContinue : null;
    if (el.uploadQcNamingSummary) {
      el.uploadQcNamingSummary.textContent = summaryText;
    }
    if (el.uploadQcNamingList) {
      const frag = document.createDocumentFragment();
      for (const issue of issues) {
        const item = document.createElement("div");
        item.className = "upload-naming-issue-item";
        const main = document.createElement("div");
        main.className = "upload-naming-issue-main";

        const names = document.createElement("div");
        names.className = "upload-naming-issue-names";
        const bad = document.createElement("span");
        bad.className = "upload-naming-bad mono";
        bad.textContent = issue.taskDir;
        names.appendChild(bad);
        if (issue.suggested) {
          const arr = document.createElement("span");
          arr.className = "upload-naming-arrow";
          arr.textContent = "→ 建议改为";
          const good = document.createElement("span");
          good.className = "upload-naming-good mono";
          good.textContent = issue.suggested;
          names.append(arr, good);
        }

        const reason = document.createElement("div");
        reason.className = "upload-naming-issue-reason";
        reason.textContent = `${issue.reason}（共 ${issue.totalCount || 0} 条，待质检 ${issue.pendingCount || 0} 条）`;
        main.append(names, reason);
        item.appendChild(main);

        if (issue.root) {
          const openBtn = document.createElement("button");
          openBtn.type = "button";
          openBtn.className = "btn btn-ghost btn-sm";
          openBtn.dataset.namingOpenDir = issue.root;
          openBtn.textContent = "打开根目录";
          item.appendChild(openBtn);
        }
        frag.appendChild(item);
      }
      el.uploadQcNamingList.replaceChildren(frag);
    }
    if (!el.uploadQcNamingDialog.open) {
      el.uploadQcNamingDialog.showModal();
    }
  }

  function setOssDialogStatus(msg, isError = false) {
    if (!el.uploadOssConfigStatus) return;
    el.uploadOssConfigStatus.textContent = msg || "";
    el.uploadOssConfigStatus.classList.toggle("is-error", Boolean(isError));
    el.uploadOssConfigStatus.hidden = !msg;
  }

  function showError(msg) {
    el.uploadErrorBanner.textContent = msg || "";
    el.uploadErrorBanner.hidden = !msg;
  }

  function showNotice(msg) {
    if (noticeTimer) {
      clearTimeout(noticeTimer);
      noticeTimer = null;
    }
    el.uploadNoticeBanner.textContent = msg || "";
    el.uploadNoticeBanner.hidden = !msg;
    if (msg) {
      noticeTimer = setTimeout(() => {
        el.uploadNoticeBanner.hidden = true;
      }, 4500);
    }
  }

  async function apiJSON(url, method = "GET", body) {
    const opts = {
      method,
      cache: "no-store",
      headers: {}
    };
    if (body !== undefined) {
      opts.headers["Content-Type"] = "application/json";
      opts.body = JSON.stringify(body);
    }
    const resp = await fetch(url, opts);
    const data = await resp.json().catch(() => ({}));
    if (!resp.ok) {
      throw new Error(data.error || `请求失败 (${resp.status})`);
    }
    return data;
  }

  function formatSecHMS(sec) {
    return formatHMS(Math.max(0, Number(sec || 0)) * 1e9);
  }

  function formatETA(sec) {
    if (!Number.isFinite(sec) || sec <= 0) return "-";
    const total = Math.ceil(sec);
    const d = Math.floor(total / 86400);
    const h = Math.floor((total % 86400) / 3600);
    const m = Math.floor((total % 3600) / 60);
    const s = total % 60;
    if (d > 0) return `${d}天${h}小时${String(m).padStart(2, "0")}分`;
    if (h > 0) return `${h}小时${String(m).padStart(2, "0")}分`;
    if (m > 0) return `${m}分${String(s).padStart(2, "0")}秒`;
    return `${s}秒`;
  }

  function formatFinishClock(unixMs) {
    if (!Number.isFinite(unixMs) || unixMs <= 0) return "";
    const finish = new Date(unixMs);
    if (Number.isNaN(finish.getTime())) return "";
    const now = new Date();
    const hh = String(finish.getHours()).padStart(2, "0");
    const mm = String(finish.getMinutes()).padStart(2, "0");
    const startOfToday = new Date(now.getFullYear(), now.getMonth(), now.getDate()).getTime();
    const startOfFinishDay = new Date(finish.getFullYear(), finish.getMonth(), finish.getDate()).getTime();
    const dayDiff = Math.round((startOfFinishDay - startOfToday) / 86400000);
    if (dayDiff === 0) return `${hh}:${mm}`;
    if (dayDiff === 1) return `明日 ${hh}:${mm}`;
    const mo = String(finish.getMonth() + 1).padStart(2, "0");
    const da = String(finish.getDate()).padStart(2, "0");
    return `${mo}-${da} ${hh}:${mm}`;
  }

  function bindEvents() {
    if (bound) return;
    bound = true;

    el.uploadAuthToggleBtn.addEventListener("click", () => {
      registerMode = !registerMode;
      syncAuthFormMode();
    });

    el.uploadAuthForm.addEventListener("submit", async (evt) => {
      evt.preventDefault();
      showError("");
      const username = el.uploadAuthUsername.value.trim();
      const password = el.uploadAuthPassword.value;
      const supplier = el.uploadAuthSupplier.value;
      if (!username || !password) {
        showError("请填写账号和密码");
        return;
      }
      if (registerMode && !supplier) {
        showError("请选择所属供应商");
        return;
      }
      el.uploadAuthSubmitBtn.disabled = true;
      el.uploadAuthSubmitBtn.textContent = registerMode ? "注册中..." : "登录中...";
      try {
        const snap = registerMode
          ? await apiJSON("/api/upload/auth/register", "POST", { username, password, supplier })
          : await apiJSON("/api/upload/auth/login", "POST", { username, password });
        el.uploadAuthPassword.value = "";
        applySnapshot(snap);
        showNotice(registerMode ? "注册并登录成功" : "云端账号已登录");
      } catch (err) {
        showError(err.message || "登录失败");
      } finally {
        el.uploadAuthSubmitBtn.disabled = false;
        syncAuthFormMode();
      }
    });

    el.uploadLogoutBtn.addEventListener("click", async () => {
      showError("");
      el.uploadLogoutBtn.disabled = true;
      try {
        const snap = await apiJSON("/api/upload/auth/logout", "POST", {});
        applySnapshot(snap);
        showNotice("已退出云端账号");
      } catch (err) {
        showError(err.message || "退出失败");
      } finally {
        el.uploadLogoutBtn.disabled = false;
      }
    });

    el.uploadRefreshCloudBtn.addEventListener("click", async () => {
      showError("");
      el.uploadRefreshCloudBtn.disabled = true;
      try {
        const snap = await apiJSON("/api/upload/auth/refresh", "POST", {});
        applySnapshot(snap);
      } catch (err) {
        applySnapshot(await apiJSON("/api/upload/state").catch(() => liveState));
        showError(err.message || "刷新云端状态失败");
      } finally {
        el.uploadRefreshCloudBtn.disabled = false;
      }
    });

    el.uploadChooseRootBtn.addEventListener("click", async () => {
      state.dirBrowsePurpose = "upload_root";
      el.dirConfirmBtn.textContent = "添加此目录到上传列表";
      el.dirDialog.showModal();
      const existingRoots = (liveState?.library?.directories || [])
        .map((d) => d.path)
        .filter(Boolean);
      if (!existingRoots.length && liveState?.library?.root) {
        existingRoots.push(liveState.library.root);
      }
      await loadDirectory("", true, {
        autoSelectDetected: true,
        existingPaths: existingRoots,
        multiSelect: true,
        confirmLabel: "添加此目录到上传列表"
      });
    });

    el.uploadRootsList?.addEventListener("click", async (evt) => {
      const ejectAllBtn = evt.target.closest("[data-eject-all]");
      if (ejectAllBtn) {
        const activeCount = liveState?.summary?.activeCount || 0;
        if (activeCount > 0 && !window.confirm(`当前仍有 ${activeCount} 条数据正在上传，一键安全退出将先暂停并保留断点，随后卸载全部已挂载磁盘，是否继续？`)) {
          return;
        }
        showError("");
        ejectAllBtn.disabled = true;
        const prevText = ejectAllBtn.textContent;
        ejectAllBtn.textContent = "卸载中...";
        try {
          const res = await apiJSON("/api/upload/roots/eject-all", "POST", {});
          if (res?.state) applySnapshot(res.state);
          showNotice(res?.message || "已安全卸载全部已挂载磁盘，可放心拔出");
        } catch (err) {
          applySnapshot(await apiJSON("/api/upload/state").catch(() => liveState));
          showError(err.message || "一键安全退出磁盘失败");
        } finally {
          ejectAllBtn.disabled = false;
          ejectAllBtn.textContent = prevText;
        }
        return;
      }

      const ejectBtn = evt.target.closest("[data-eject-root]");
      if (ejectBtn) {
        const rootPath = ejectBtn.dataset.ejectRoot || "";
        const diskLabel = ejectBtn.dataset.diskLabel || rootPath;
        if (!rootPath) return;
        const activeCount = liveState?.summary?.activeCount || 0;
        if (activeCount > 0 && !window.confirm(`当前仍有 ${activeCount} 条数据正在上传，安全退出磁盘 ${diskLabel} 将先停止该盘任务并保留断点，随后卸载磁盘，是否继续？`)) {
          return;
        }
        showError("");
        ejectBtn.disabled = true;
        const prevText = ejectBtn.textContent;
        ejectBtn.textContent = "卸载中...";
        try {
          const res = await apiJSON("/api/upload/roots/eject", "POST", { path: rootPath });
          if (res?.state) applySnapshot(res.state);
          showNotice(res?.message || `磁盘 ${diskLabel} 已安全卸载，可放心拔出`);
        } catch (err) {
          applySnapshot(await apiJSON("/api/upload/state").catch(() => liveState));
          showError(err.message || `安全退出磁盘 ${diskLabel} 失败`);
        } finally {
          ejectBtn.disabled = false;
          ejectBtn.textContent = prevText;
        }
        return;
      }

      const btn = evt.target.closest("[data-remove-root]");
      if (!btn) return;
      const rootPath = btn.dataset.removeRoot || "";
      if (!rootPath) return;
      showError("");
      btn.disabled = true;
      try {
        const snap = await apiJSON("/api/upload/roots/remove", "POST", { path: rootPath });
        applySnapshot(snap);
        showNotice(`已移除上传目录：${rootPath}`);
      } catch (err) {
        showError(err.message || "移除目录失败");
      } finally {
        btn.disabled = false;
      }
    });

    el.uploadRefreshLibBtn.addEventListener("click", async () => {
      showError("");
      scanningRoots = true;
      el.uploadRefreshLibBtn.disabled = true;
      el.uploadRefreshLibBtn.textContent = "扫描中...";
      el.uploadChooseRootBtn.disabled = true;
      try {
        const snap = await apiJSON("/api/upload/refresh", "POST", {});
        applySnapshot(snap);
        showNotice("已刷新上传目录");
      } catch (err) {
        showError(err.message || "刷新目录失败");
      } finally {
        scanningRoots = false;
        el.uploadRefreshLibBtn.textContent = "刷新目录";
        el.uploadChooseRootBtn.disabled = false;
        if (liveState) renderProgressAndKPIs(liveState);
      }
    });

    el.uploadCheckOnlyBtn.addEventListener("click", async () => {
      showError("");
      el.uploadCheckOnlyBtn.disabled = true;
      el.uploadCheckOnlyBtn.textContent = "核对中...";
      try {
        const res = await apiJSON("/api/upload/reconcile", "POST", { retry: false, enqueue: false, includeUploaded: true });
        const parts = [
          `检查 ${res.checked || 0} 条`,
          `已上传复核通过 ${res.verified || 0} 条`,
          `新确认补回执 ${res.confirmed || 0} 条`,
        ];
        if (res.missingOnCloud > 0) {
          parts.push(`云端未查到 ${res.missingOnCloud} 条`);
        }
        showNotice(`云端核对完成：${parts.join("，")}（未触发上传）${res.errors?.length ? `，${res.errors.length} 条异常` : ""}`);
        if (res.errors?.length) {
          showError(res.errors.slice(0, 6).map((e) => `${e.id}: ${e.error}`).join("；"));
        }
      } catch (err) {
        showError(err.message || "核对云端状态失败");
      } finally {
        el.uploadCheckOnlyBtn.disabled = false;
        el.uploadCheckOnlyBtn.textContent = "核对云端状态";
      }
    });

    el.uploadReconcileBtn.addEventListener("click", async () => {
      showError("");
      el.uploadReconcileBtn.disabled = true;
      el.uploadReconcileBtn.textContent = "入队中...";
      try {
        const res = await apiJSON("/api/upload/reconcile", "POST", { retry: true, enqueue: true });
        showNotice(`已开始手动批量上传：检查 ${res.checked || 0} 条，已确认 ${res.confirmed || 0} 条，加入队列 ${res.queued || 0} 条${res.errors?.length ? `，${res.errors.length} 条异常` : ""}`);
        if (res.errors?.length) {
          showError(res.errors.slice(0, 6).map((e) => `${e.id}: ${e.error}`).join("；"));
        }
      } catch (err) {
        showError(err.message || "核对与上传失败");
      } finally {
        el.uploadReconcileBtn.disabled = false;
        el.uploadReconcileBtn.textContent = "开始上传全部合格数据";
      }
    });

    el.uploadRetryFailedBtn?.addEventListener("click", async () => {
      if (retryingFailedBatch) return;
      showError("");
      retryingFailedBatch = true;
      el.uploadRetryFailedBtn.disabled = true;
      try {
        const res = await apiJSON("/api/upload/retry-failed", "POST", {});
        const queued = res.queued || 0;
        const confirmed = res.confirmed || 0;
        const errCount = res.errors?.length || 0;
        if (queued === 0 && confirmed === 0 && errCount === 0) {
          showNotice("当前没有可重试的上传失败条目");
        } else {
          const parts = [`加入队列 ${queued} 条`];
          if (confirmed > 0) parts.push(`云端已确认 ${confirmed} 条`);
          if (errCount > 0) parts.push(`${errCount} 条异常`);
          showNotice(`批量重试失败项完成：${parts.join("，")}`);
        }
        if (errCount > 0) {
          showError(res.errors.slice(0, 6).map((e) => `${e.id}: ${e.error}`).join("；"));
        }
      } catch (err) {
        showError(err.message || "批量重试失败项失败");
      } finally {
        retryingFailedBatch = false;
        if (liveState) renderProgressAndKPIs(liveState);
      }
    });

    el.uploadViewOssBtn.addEventListener("click", async () => {
      setOssDialogStatus("");
      renderOssConfigDialog(liveState);
      el.uploadOssConfigDialog.showModal();

      const freshSnap = await apiJSON("/api/upload/state").catch(() => null);
      if (freshSnap) {
        applySnapshot(freshSnap);
      }
      const cur = freshSnap || liveState;
      const c = cur?.cloud || {};
      const ossCfg = cur?.ossConfig || {};
      const hasPassTodo = Array.isArray(cur?.library?.episodes)
        && cur.library.episodes.some((ep) => ep.status === "pass" && !ep.uploaded && !ep.error);
      if (c.loggedIn && !c.locked && !ossCfg.lastAccessKeyId && hasPassTodo) {
        await fetchOssCredentials({ auto: true });
      }
    });

    el.uploadOssFetchCredBtn.addEventListener("click", () => {
      fetchOssCredentials({ auto: false });
    });

    el.uploadOssCopyConfigBtn.addEventListener("click", async () => {
      const ossCfg = liveState?.ossConfig;
      if (!ossCfg?.lastAccessKeyId || !ossCfg?.lastAccessKeySecret) {
        setOssDialogStatus("当前尚无可用的 AccessKey 凭据，请先获取 OSS 凭据。", true);
        return;
      }
      const lines = [
        "[default]",
        `accessKeyID=${ossCfg.lastAccessKeyId}`,
        `accessKeySecret=${ossCfg.lastAccessKeySecret}`,
        `region=${ossCfg.region || "cn-beijing"}`,
        `endpoint=https://${ossCfg.effectiveEndpoint || PUBLIC_ENDPOINT}`
      ];
      if (ossCfg.lastSecurityToken) {
        lines.push(`stsToken=${ossCfg.lastSecurityToken}`);
      }
      try {
        await navigator.clipboard.writeText(`${lines.join("\n")}\n`);
        setOssDialogStatus("已复制 ossutil 配置片段到剪贴板。");
      } catch (_) {
        setOssDialogStatus("当前浏览器不支持剪贴板写入，请手动选中凭据复制。", true);
      }
    });

    el.uploadOssConfigBody.addEventListener("click", async (evt) => {
      const btn = evt.target.closest("[data-oss-copy]");
      if (!btn) return;
      const val = btn.dataset.ossCopy || "";
      if (!val) return;
      try {
        await navigator.clipboard.writeText(val);
        const orig = btn.textContent;
        btn.textContent = "已复制";
        setTimeout(() => {
          btn.textContent = orig;
        }, 1500);
      } catch (_) {
        setOssDialogStatus("当前浏览器不支持剪贴板写入，请手动选中文本复制。", true);
      }
    });

    el.uploadOssEditBtn.addEventListener("click", () => {
      el.uploadOssConfigDialog.close();
      el.uploadOpenSettingsBtn.click();
    });

    el.uploadPauseAfterActiveBtn?.addEventListener("click", async () => {
      showError("");
      const isDraining = Boolean(liveState?.paused && liveState?.pauseDraining);
      const mode = isDraining ? "immediate" : "after_active";
      try {
        const snap = await apiJSON("/api/upload/pause", "POST", { mode });
        applySnapshot(snap);
      } catch (err) {
        showError(err.message || "切换上传暂停模式失败");
      }
    });

    el.uploadPauseResumeBtn.addEventListener("click", async () => {
      showError("");
      const isPaused = Boolean(liveState?.paused);
      try {
        const snap = await apiJSON(
          isPaused ? "/api/upload/resume" : "/api/upload/pause",
          "POST",
          isPaused ? {} : { mode: "immediate" }
        );
        applySnapshot(snap);
      } catch (err) {
        showError(err.message || "切换上传状态失败");
      }
    });

    el.uploadFilterChips.addEventListener("click", (evt) => {
      const btn = evt.target.closest("[data-upload-filter]");
      if (!btn) return;
      filterMode = btn.dataset.uploadFilter || "all";
      for (const chip of el.uploadFilterChips.querySelectorAll("[data-upload-filter]")) {
        chip.classList.toggle("is-active", chip === btn);
      }
      renderTable();
    });

    const applyKeywordFilterNow = () => {
      if (keywordDebounceTimer) {
        clearTimeout(keywordDebounceTimer);
        keywordDebounceTimer = null;
      }
      const nextKeyword = el.uploadKeywordInput.value.trim().toLowerCase();
      if (nextKeyword === keyword) return;
      keyword = nextKeyword;
      renderTable();
    };

    el.uploadKeywordInput.addEventListener("input", () => {
      if (keywordDebounceTimer) {
        clearTimeout(keywordDebounceTimer);
      }
      const nextKeyword = el.uploadKeywordInput.value.trim().toLowerCase();
      if (!nextKeyword) {
        applyKeywordFilterNow();
        return;
      }
      keywordDebounceTimer = setTimeout(applyKeywordFilterNow, 150);
    });

    el.uploadKeywordInput.addEventListener("search", applyKeywordFilterNow);

    el.uploadOpenQcBtn?.addEventListener("click", () => {
      const issues = Array.isArray(liveState?.library?.taskDirIssues) ? liveState.library.taskDirIssues : [];
      if (issues.length > 0) {
        const totalBad = issues.reduce((acc, item) => acc + (item.totalCount || 0), 0);
        openNamingImpactConfirm(
          issues,
          `当前已加载目录中有 ${issues.length} 个任务文件夹不符合严格命名规范（PRT-数字_site_数字_op数字，共涉及 ${totalBad} 条数据）。建议先修改文件夹名并点击「刷新目录」后再开始质检。`,
          () => qcController.open()
        );
        return;
      }
      qcController.open();
    });

    el.uploadTaskLookupBtn?.addEventListener("click", () => {
      setTaskLookupError("");
      if (!el.uploadTaskLookupDialog?.open) {
        el.uploadTaskLookupDialog?.showModal();
      }
      el.uploadTaskLookupInput?.focus();
      el.uploadTaskLookupInput?.select();
      void loadTaskLookupList({ refreshCloud: false });
    });

    el.uploadTaskLookupInput?.addEventListener("input", () => {
      renderTaskLookupList();
    });

    el.uploadTaskLookupClearBtn?.addEventListener("click", () => {
      if (el.uploadTaskLookupInput) {
        el.uploadTaskLookupInput.value = "";
        el.uploadTaskLookupInput.focus();
      }
      renderTaskLookupList();
    });

    el.uploadTaskLookupRefreshBtn?.addEventListener("click", () => {
      void loadTaskLookupList({ refreshCloud: true });
    });

    el.uploadTaskLookupList?.addEventListener("click", async (evt) => {
      const copyBtn = evt.target.closest("[data-task-copy]");
      if (!copyBtn) return;
      const val = copyBtn.dataset.taskCopy || "";
      if (!val) return;
      try {
        await navigator.clipboard.writeText(val);
        const orig = copyBtn.textContent;
        copyBtn.textContent = "已复制";
        setTimeout(() => {
          copyBtn.textContent = orig;
        }, 1400);
      } catch (_) {
        setTaskLookupError("当前浏览器不支持剪贴板写入，请手动选中任务编号复制。");
      }
    });

    el.uploadTaskDirIssuesList?.addEventListener("click", async (evt) => {
      const filterBtn = evt.target.closest("[data-naming-filter]");
      if (filterBtn) {
        const dirName = filterBtn.dataset.namingFilter || "";
        if (el.uploadKeywordInput) {
          el.uploadKeywordInput.value = dirName;
          applyKeywordFilterNow();
          el.uploadKeywordInput.scrollIntoView({ behavior: "smooth", block: "center" });
        }
        return;
      }
      const copyBtn = evt.target.closest("[data-naming-copy]");
      if (copyBtn) {
        const val = copyBtn.dataset.namingCopy || "";
        if (!val) return;
        try {
          await navigator.clipboard.writeText(val);
          const orig = copyBtn.textContent;
          copyBtn.textContent = "已复制";
          setTimeout(() => {
            copyBtn.textContent = orig;
          }, 1400);
        } catch (_) {
          showError("当前浏览器不支持剪贴板写入，请手动复制建议目录名。");
        }
        return;
      }
      const openBtn = evt.target.closest("[data-naming-open-dir]");
      if (openBtn) {
        const targetPath = openBtn.dataset.namingOpenDir || "";
        if (!targetPath) return;
        try {
          await apiJSON("/api/fs/open", "POST", { path: targetPath });
        } catch (err) {
          showError(err?.message || "打开目录失败");
        }
      }
    });

    el.uploadQcNamingList?.addEventListener("click", async (evt) => {
      const openBtn = evt.target.closest("[data-naming-open-dir]");
      if (!openBtn) return;
      const targetPath = openBtn.dataset.namingOpenDir || "";
      if (!targetPath) return;
      try {
        await apiJSON("/api/fs/open", "POST", { path: targetPath });
      } catch (err) {
        showError(err?.message || "打开目录失败");
      }
    });

    el.uploadQcNamingCancelBtn?.addEventListener("click", () => {
      pendingNamingConfirmAction = null;
      if (el.uploadQcNamingDialog?.open) {
        el.uploadQcNamingDialog.close("cancel");
      }
    });

    el.uploadQcNamingContinueBtn?.addEventListener("click", () => {
      const nextAction = pendingNamingConfirmAction;
      pendingNamingConfirmAction = null;
      if (el.uploadQcNamingDialog?.open) {
        el.uploadQcNamingDialog.close("continue");
      }
      nextAction?.();
    });

    el.uploadQcNamingDialog?.addEventListener("close", () => {
      pendingNamingConfirmAction = null;
    });

    el.uploadTableContainer.addEventListener("click", async (evt) => {
      const actionBtn = evt.target.closest("[data-up-action]");
      if (!actionBtn) return;
      const action = actionBtn.dataset.upAction;
      const rowID = actionBtn.dataset.upId || "";
      const rowPath = actionBtn.dataset.upPath || "";
      const rowFile = actionBtn.dataset.upFile || "";
      showError("");
      try {
        if (action === "play-left") {
          if (rowID) {
            rowInspectStartMap.set(rowID, new Date().toISOString());
          }
          if (typeof playFileLeftEye === "function") {
            const fullPath = rowFile ? joinFilePath(rowPath, rowFile) : "";
            await playFileLeftEye(fullPath, rowID);
          }
        } else if (action === "qc-pass" || action === "qc-fail") {
          const executeRowReview = async () => {
            const status = action === "qc-pass" ? "pass" : "fail";
            const startedAt = rowInspectStartMap.get(rowID) || new Date(Date.now() - 1000).toISOString();
            const payload = { id: rowID, status, startedAt };
            if (status === "pass") {
              payload.taskOutcome = "Success";
              payload.taskVariation = "";
            } else {
              payload.taskOutcome = "Failure";
            }
            actionBtn.disabled = true;
            try {
              const res = await apiJSON("/api/upload/review", "POST", payload);
              rowInspectStartMap.delete(rowID);
              if (res.patch) {
                applyPatch(res.patch);
              } else if (res.state) {
                applySnapshot(res.state);
              }
              const label = status === "pass"
                ? `已记录质检合格，任务结果为 ${payload.taskOutcome}`
                : `已保存 ${payload.taskOutcome}，录制已归档至 fail_data。`;
              showNotice(res.warning ? `${rowID} ${label}（${res.warning}）` : `${rowID} · ${label}`);
            } catch (err) {
              showError(err.message || "质检提交失败");
            } finally {
              actionBtn.disabled = false;
            }
          };
          const taskDir = extractTaskDirFromEpisodeId(rowID);
          const namingIssue = taskDirIssueMap.get(taskDir);
          if (namingIssue && !confirmedNamingDirs.has(taskDir)) {
            openNamingImpactConfirm(
              [namingIssue],
              `条目所属任务目录「${taskDir}」不符合严格命名规范（PRT-数字_site_数字_op数字），建议先修改文件夹名并点击「刷新目录」后再质检。`,
              () => {
                confirmedNamingDirs.add(taskDir);
                void executeRowReview();
              }
            );
            return;
          }
          await executeRowReview();
        } else if (action === "qc-undo") {
          actionBtn.disabled = true;
          try {
            const res = await apiJSON("/api/upload/review/undo", "POST", { id: rowID });
            rowInspectStartMap.delete(rowID);
            if (res.patch) {
              applyPatch(res.patch);
            } else if (res.state) {
              applySnapshot(res.state);
            }
            showNotice(`${rowID} · 已撤销为待质检，目录已恢复。`);
          } finally {
            actionBtn.disabled = false;
          }
        } else if (action === "enqueue" || action === "retry") {
          const url = action === "retry" ? "/api/upload/retry" : "/api/upload/enqueue";
          const payload = action === "retry" ? { id: rowID } : { ids: [rowID] };
          const res = await apiJSON(url, "POST", payload);
          if (res.errors?.length) {
            showError(res.errors.map((e) => `${e.id}: ${e.error}`).join("；"));
          } else {
            showNotice(`已加入上传队列：${rowID}`);
          }
        } else if (action === "cancel") {
          const snap = await apiJSON("/api/upload/cancel", "POST", { id: rowID });
          applySnapshot(snap);
          showNotice(`已撤销上传：${rowID}`);
        } else if (action === "open") {
          await apiJSON("/api/fs/open", "POST", { path: rowPath });
        }
      } catch (err) {
        showError(err.message || "操作失败");
      }
    });

    const syncClientVersionInputState = () => {
      const autoFollow = Boolean(el.upSetAutoFollowVersion?.checked);
      if (el.upSetClientVersion) {
        el.upSetClientVersion.disabled = autoFollow;
        el.upSetClientVersion.required = !autoFollow;
        el.upSetClientVersion.title = autoFollow
          ? "已开启自动更新，版本号将随云端策略自动同步；取消勾选可手动固定版本"
          : "手动固定上报给云端的兼容客户端版本号";
      }
      if (el.upSetClientVersionLabel) {
        el.upSetClientVersionLabel.textContent = autoFollow ? "自动同步" : "手动固定";
        el.upSetClientVersionLabel.classList.toggle("is-manual", !autoFollow);
      }
    };

    el.uploadOpenSettingsBtn.addEventListener("click", () => {
      const s = liveState?.settings || {};
      el.upSetApiUrl.value = s.apiUrl || "http://8.141.26.175";
      el.upSetClientVersion.value = liveState?.cloud?.appVersion || s.clientVersion || "1.2.24";
      if (el.upSetAutoFollowVersion) {
        el.upSetAutoFollowVersion.checked = s.autoFollowVersion !== false;
      }
      syncClientVersionInputState();
      el.upSetInternalEndpoint.checked = Boolean(s.useInternalEndpoint);
      el.upSetEndpointPreview.textContent = el.upSetInternalEndpoint.checked ? INTERNAL_ENDPOINT : PUBLIC_ENDPOINT;
      el.upSetConcurrency.value = String(s.concurrency || 4);
      el.upSetNetWaitMinutes.value = String(s.netWaitMinutes ?? 30);
      el.upSetError.hidden = true;
      el.upSetError.textContent = "";
      el.uploadSettingsDialog.showModal();
    });

    el.upSetAutoFollowVersion?.addEventListener("change", syncClientVersionInputState);

    el.upSetInternalEndpoint.addEventListener("change", () => {
      el.upSetEndpointPreview.textContent = el.upSetInternalEndpoint.checked ? INTERNAL_ENDPOINT : PUBLIC_ENDPOINT;
    });

    el.uploadSettingsForm.addEventListener("submit", async (evt) => {
      evt.preventDefault();
      el.upSetError.hidden = true;
      el.upSetSaveBtn.disabled = true;
      try {
        const autoFollow = Boolean(el.upSetAutoFollowVersion?.checked);
        const fallbackVer = liveState?.cloud?.appVersion || liveState?.settings?.clientVersion || "1.2.24";
        const saved = await apiJSON("/api/upload/settings", "POST", {
          apiUrl: el.upSetApiUrl.value.trim(),
          clientVersion: (autoFollow ? fallbackVer : el.upSetClientVersion.value.trim()) || fallbackVer,
          autoFollowVersion: autoFollow,
          useInternalEndpoint: Boolean(el.upSetInternalEndpoint.checked),
          concurrency: Number(el.upSetConcurrency.value),
          netWaitMinutes: Number(el.upSetNetWaitMinutes.value)
        });
        if (liveState) {
          liveState.settings = saved;
        }
        el.uploadSettingsDialog.close("saved");
        showNotice("上传设置已保存并立即生效");
      } catch (err) {
        el.upSetError.textContent = err.message || "保存设置失败";
        el.upSetError.hidden = false;
      } finally {
        el.upSetSaveBtn.disabled = false;
      }
    });

    el.uploadAutoNetdiskToggle?.addEventListener("change", async () => {
      const enabled = Boolean(el.uploadAutoNetdiskToggle.checked);
      el.uploadAutoNetdiskToggle.disabled = true;
      try {
        const res = await apiJSON("/api/netdisk/config/auto-upload", "POST", { autoUploadAfterOss: enabled });
        syncNetdiskAutoUploadUI(res.config);
        if (enabled && !res.config?.autoDestPath && !(res.config?.autoDestFileId > 0)) {
          showNotice("已开启「传完自动传网盘」，请点击右侧按钮选定默认云端目标目录");
          openNetdiskSettings?.("transfer");
        } else {
          showNotice(enabled ? "已开启：本批 OSS 上传完成后将自动接力上传网盘" : "已关闭 OSS 完成后自动上传网盘");
        }
      } catch (err) {
        el.uploadAutoNetdiskToggle.checked = !enabled;
        showError(err.message || "更新自动传网盘开关失败");
      } finally {
        el.uploadAutoNetdiskToggle.disabled = false;
      }
    });

    el.uploadAutoNetdiskDestBtn?.addEventListener("click", () => {
      openNetdiskSettings?.("transfer");
    });

    logPanel.bind();

    document.addEventListener("visibilitychange", () => {
      if (!shouldDeferMainRender()) {
        if (liveState && pendingSnapshotRender) {
          pendingSnapshotRender = false;
          scheduleRender();
        }
        logPanel.flushIfVisible();
      }
    });

    window.addEventListener("beforeunload", () => {
      tableRenderVersion += 1;
      if (keywordDebounceTimer) {
        clearTimeout(keywordDebounceTimer);
        keywordDebounceTimer = null;
      }
      qcController.close({ beacon: true });
      logPanel.destroy();
      closeEvents();
    });
  }

  function syncAuthFormMode() {
    el.uploadAuthSupplierField.hidden = !registerMode;
    el.uploadAuthSupplier.required = registerMode;
    el.uploadAuthPassword.autocomplete = registerMode ? "new-password" : "current-password";
    el.uploadAuthSubmitBtn.textContent = registerMode ? "注册并登录" : "登录";
    el.uploadAuthToggleBtn.textContent = registerMode ? "已有账号，返回登录" : "注册新账号";
  }

  function formatNetdiskSpaceTag(space) {
    if (space === "org") return "部门";
    if (space === "group") return "群组";
    if (space === "shared") return "共享";
    return "个人";
  }

  function syncNetdiskAutoUploadUI(cfg) {
    if (!cfg) return;
    const enabled = Boolean(cfg.autoUploadAfterOss);
    if (el.uploadAutoNetdiskToggle) {
      el.uploadAutoNetdiskToggle.checked = enabled;
      el.uploadAutoNetdiskToggle.closest(".upload-auto-nd-toggle")?.classList.toggle("is-enabled", enabled);
    }
    if (el.uploadAutoNetdiskDestBtn) {
      const hasDest = Boolean(cfg.autoDestPath) || Number(cfg.autoDestFileId || 0) > 0;
      if (hasDest) {
        const label = `[${formatNetdiskSpaceTag(cfg.autoDestSpace)}] ${cfg.autoDestPath || `#${cfg.autoDestFileId}`}`;
        el.uploadAutoNetdiskDestBtn.textContent = `网盘目标: ${label}`;
        el.uploadAutoNetdiskDestBtn.title = `默认云端目标目录：${label}${cfg.autoDestFileId > 0 ? ` (#${cfg.autoDestFileId})` : ""}（点击修改）`;
        el.uploadAutoNetdiskDestBtn.classList.add("is-configured");
      } else {
        el.uploadAutoNetdiskDestBtn.textContent = "网盘目标: 未设置";
        el.uploadAutoNetdiskDestBtn.title = "点击打开网盘设置配置自动接力与默认云端目标目录";
        el.uploadAutoNetdiskDestBtn.classList.remove("is-configured");
      }
    }
  }

  async function refreshNetdiskAutoUploadConfig() {
    try {
      const res = await apiJSON("/api/netdisk/config");
      if (res?.config) {
        syncNetdiskAutoUploadUI(res.config);
      }
    } catch (_) {
      // 网盘模块未启用时静默忽略
    }
  }

  function handleNetdiskHandoffEvent(payload) {
    if (!payload || !payload.status) return;
    if (payload.status === "started" || payload.status === "all_duplicate") {
      showNotice(payload.message || "OSS 本批上传已完成，已自动同步网盘状态");
      if (payload.status === "started" && payload.autoSwitch) {
        onNetdiskHandoff?.(payload);
      }
      return;
    }
    if (el.uploadWarnBanner) {
      el.uploadWarnBanner.replaceChildren();
      const wrap = document.createElement("div");
      wrap.style.display = "flex";
      wrap.style.alignItems = "center";
      wrap.style.justifyContent = "space-between";
      wrap.style.gap = "0.6rem";
      wrap.style.flexWrap = "wrap";
      const txt = document.createElement("span");
      txt.textContent = payload.message || "网盘自动接力未触发，请检查网盘设置";
      wrap.appendChild(txt);
      if (payload.needOpenSettings && typeof openNetdiskSettings === "function") {
        const btn = document.createElement("button");
        btn.type = "button";
        btn.className = "btn btn-secondary btn-sm";
        btn.textContent = "打开网盘设置";
        btn.addEventListener("click", () => {
          openNetdiskSettings(payload.status === "need_login" ? "account" : "transfer");
        });
        wrap.appendChild(btn);
      }
      el.uploadWarnBanner.appendChild(wrap);
      el.uploadWarnBanner.hidden = false;
    }
  }

  async function init() {
    bindEvents();
    const snap = await apiJSON("/api/upload/state");
    applySnapshot(snap);
    void refreshNetdiskAutoUploadConfig();
    if (snap?.batchQcActive && !el.uploadQcDialog?.open) {
      apiJSON("/api/upload/qc/session", "POST", { active: false })
        .then((nextSnap) => {
          if (nextSnap) applySnapshot(nextSnap);
        })
        .catch(() => {});
    }
    connectEvents();
  }

  async function openRoots(dirPaths) {
    const list = (Array.isArray(dirPaths) ? dirPaths : [dirPaths]).map((p) => String(p || "").trim()).filter(Boolean);
    if (!list.length) return;
    if (list.length === 1) {
      await openRoot(list[0]);
      return;
    }
    showError("");
    scanningRoots = true;
    el.uploadChooseRootBtn.disabled = true;
    el.uploadChooseRootBtn.textContent = "扫描中...";
    el.uploadRefreshLibBtn.disabled = true;
    const added = [];
    const errors = [];
    let lastSnap = null;
    try {
      for (const dirPath of list) {
        try {
          lastSnap = await apiJSON("/api/upload/roots/add", "POST", { path: dirPath });
          applySnapshot(lastSnap);
          added.push(dirPath);
        } catch (err) {
          errors.push(`${dirPath}: ${err.message || "添加失败"}`);
        }
      }
      if (added.length > 0) {
        const count = lastSnap?.library?.directories?.length || added.length;
        showNotice(`已批量添加 ${added.length} 个上传目录（当前共 ${count} 个目录，未自动上传，请点击“开始上传全部合格数据”或单行“上传”）`);
      }
      if (errors.length > 0) {
        showError(errors.join("；"));
      }
    } finally {
      scanningRoots = false;
      el.uploadChooseRootBtn.disabled = false;
      el.uploadChooseRootBtn.textContent = "添加上传目录";
      if (liveState) renderProgressAndKPIs(liveState);
    }
  }

  async function openRoot(dirPath) {
    showError("");
    scanningRoots = true;
    el.uploadChooseRootBtn.disabled = true;
    el.uploadChooseRootBtn.textContent = "扫描中...";
    el.uploadRefreshLibBtn.disabled = true;
    try {
      const snap = await apiJSON("/api/upload/roots/add", "POST", { path: dirPath });
      applySnapshot(snap);
      const count = snap.library?.directories?.length || (snap.library?.root ? 1 : 0);
      showNotice(`已添加上传目录：${dirPath}（当前共 ${count} 个目录，未自动上传，请点击“开始上传全部合格数据”或单行“上传”）`);
    } catch (err) {
      showError(err.message || "添加上传目录失败");
    } finally {
      scanningRoots = false;
      el.uploadChooseRootBtn.disabled = false;
      el.uploadChooseRootBtn.textContent = "添加上传目录";
      if (liveState) renderProgressAndKPIs(liveState);
    }
  }

  function connectEvents() {
    if (eventSource) return;
    eventSource = new EventSource("/api/upload/events");
    const onJSON = (type, handler) => {
      eventSource.addEventListener(type, (evt) => {
        try {
          handler(JSON.parse(evt.data));
        } catch (_) {
          // 忽略无效帧
        }
      });
    };
    onJSON("state", applySnapshot);
    onJSON("progress", applyProgress);
    onJSON("patch", applyPatch);
    onJSON("log", (payload) => logPanel.applyEvent(payload));
    onJSON("netdisk_handoff", handleNetdiskHandoffEvent);
    eventSource.onerror = () => {
      closeEvents();
      if (!reconnectTimer) {
        reconnectTimer = setTimeout(() => {
          reconnectTimer = null;
          connectEvents();
        }, 2000);
      }
    };
  }

  function closeEvents() {
    if (reconnectTimer) {
      clearTimeout(reconnectTimer);
      reconnectTimer = null;
    }
    if (eventSource) {
      eventSource.close();
      eventSource = null;
    }
  }

  function syncActiveBadge(summary) {
    const activeTotal = (summary?.activeCount || 0) + (summary?.queuedCount || 0);
    state.uploadActiveCount = summary?.activeCount || 0;
    setText(el.uploadActiveBadge, activeTotal);
    el.uploadActiveBadge.hidden = activeTotal === 0;
  }

  function rebuildTaskIndexes(tasks) {
    liveTaskMap = new Map();
    liveTaskIndexMap = new Map();
    for (let i = 0; i < tasks.length; i += 1) {
      const t = tasks[i];
      liveTaskMap.set(t.id, t);
      liveTaskIndexMap.set(t.id, i);
    }
  }

  function countRetryableFailed() {
    const episodes = liveState?.library?.episodes;
    if (!Array.isArray(episodes) || episodes.length === 0 || liveTaskMap.size === 0) {
      return 0;
    }
    let count = 0;
    for (const [id, task] of liveTaskMap) {
      if (!task || task.status !== "error") continue;
      const idx = liveEpisodeIndexMap.get(id);
      if (idx === undefined) continue;
      const ep = episodes[idx];
      if (ep && ep.status === "pass" && !ep.uploaded && !ep.error) {
        count += 1;
      }
    }
    return count;
  }

  function isEpisodeQcInspectable(ep) {
    return Boolean(ep && !ep.uploaded && !ep.error && ep.fileName);
  }

  function rebuildEpisodeIndex(episodes) {
    liveEpisodeIndexMap = new Map();
    let pendingCount = 0;
    let inspectableCount = 0;
    for (let i = 0; i < episodes.length; i += 1) {
      const ep = episodes[i];
      liveEpisodeIndexMap.set(ep.id, i);
      if (isEpisodeQcInspectable(ep)) {
        inspectableCount += 1;
        if (ep.status === "pending") pendingCount += 1;
      }
    }
    cachedPendingQcCount = pendingCount;
    cachedQcInspectableCount = inspectableCount;
  }

  function upsertEpisodes(list, indexMap, items) {
    for (const item of items) {
      const idx = indexMap.get(item.id);
      if (idx !== undefined && list[idx]?.id === item.id) {
        const prev = list[idx];
        if (isEpisodeQcInspectable(prev)) {
          cachedQcInspectableCount -= 1;
          if (prev.status === "pending") cachedPendingQcCount -= 1;
        }
        list[idx] = item;
      } else {
        indexMap.set(item.id, list.length);
        list.push(item);
      }
      if (isEpisodeQcInspectable(item)) {
        cachedQcInspectableCount += 1;
        if (item.status === "pending") cachedPendingQcCount += 1;
      }
    }
    if (cachedQcInspectableCount < 0) cachedQcInspectableCount = 0;
    if (cachedPendingQcCount < 0) cachedPendingQcCount = 0;
  }

  function upsertById(list, indexMap, items, valueMap = null) {
    for (const item of items) {
      const idx = indexMap.get(item.id);
      if (idx !== undefined && list[idx]?.id === item.id) {
        list[idx] = item;
      } else {
        indexMap.set(item.id, list.length);
        list.push(item);
      }
      if (valueMap) valueMap.set(item.id, item);
    }
  }

  function applySnapshot(snap) {
    if (!snap) return;
    // 并发质检/刷新返回乱序快照时，拒绝版本号倒退的过期状态覆盖（服务端重启/日志重置除外）
    const curVer = Number(liveState?.library?.version || 0);
    const nextVer = Number(snap.library?.version || 0);
    if (!snap.logsReset && curVer > 0 && nextVer > 0 && nextVer < curVer) {
      return;
    }
    const reusedEpisodes = Boolean(snap.library?.episodesOmitted && liveState?.library?.episodes);
    if (reusedEpisodes) {
      snap.library.episodes = liveState.library.episodes;
      if (!Array.isArray(snap.library.taskDirIssues) && Array.isArray(liveState.library.taskDirIssues)) {
        snap.library.taskDirIssues = liveState.library.taskDirIssues;
      }
    }
    rebuildTaskDirIssueMap(snap.library?.taskDirIssues);
    const reusedTasks = Boolean(snap.tasksOmitted && Array.isArray(liveState?.tasks));
    snap.tasks = reusedTasks ? liveState.tasks : (Array.isArray(snap.tasks) ? snap.tasks : []);
    liveState = snap;
    if (!reusedTasks || liveTaskIndexMap.size !== snap.tasks.length) {
      rebuildTaskIndexes(snap.tasks);
    }
    const episodes = snap.library?.episodes || [];
    if (!reusedEpisodes || liveEpisodeIndexMap.size !== episodes.length) {
      rebuildEpisodeIndex(episodes);
    }
    if (snap.logsReset || (Array.isArray(snap.logs) && snap.logs.length > 0)) {
      logPanel.applyEvent({
        seq: snap.logSeq || 0,
        logs: snap.logs || [],
        reset: Boolean(snap.logsReset)
      });
    }

    syncActiveBadge(snap.summary);
    if (shouldDeferMainRender()) {
      pendingSnapshotRender = true;
      return;
    }
    pendingSnapshotRender = false;
    scheduleRender();
  }

  function applyPatch(patch) {
    if (!patch || !liveState) return;
    liveState.summary = patch.summary || liveState.summary;
    liveState.paused = Boolean(patch.paused);
    liveState.pauseDraining = Boolean(patch.pauseDraining);

    if (Array.isArray(patch.episodes) && patch.episodes.length > 0) {
      if (!liveState.library) liveState.library = { episodes: [] };
      if (!Array.isArray(liveState.library.episodes)) liveState.library.episodes = [];
      upsertEpisodes(liveState.library.episodes, liveEpisodeIndexMap, patch.episodes);
    }
    if (Array.isArray(patch.removedTaskIds) && patch.removedTaskIds.length > 0 && Array.isArray(liveState.tasks)) {
      const removedSet = new Set(patch.removedTaskIds);
      liveState.tasks = liveState.tasks.filter((t) => !removedSet.has(t.id));
      for (const id of removedSet) {
        pendingProgressIds.delete(id);
      }
      rebuildTaskIndexes(liveState.tasks);
    }
    if (Array.isArray(patch.tasks) && patch.tasks.length > 0) {
      if (!Array.isArray(liveState.tasks)) liveState.tasks = [];
      upsertById(liveState.tasks, liveTaskIndexMap, patch.tasks, liveTaskMap);
    }

    syncActiveBadge(liveState.summary);
    if (shouldDeferMainRender()) {
      pendingSnapshotRender = true;
      return;
    }
    scheduleRender();
  }

  function applyProgress(prog) {
    if (!prog || !liveState) return;
    liveState.summary = prog.summary || liveState.summary;
    liveState.paused = Boolean(prog.paused);
    liveState.pauseDraining = Boolean(prog.pauseDraining);
    liveState.scanProgress = prog.scanProgress || null;

    const activeTasks = prog.activeTasks || [];
    if (!Array.isArray(liveState.tasks)) {
      liveState.tasks = [];
    }
    let needFullTable = false;
    for (const at of activeTasks) {
      const existing = liveTaskMap.get(at.id);
      if (existing) {
        if (existing.status !== at.status) {
          needFullTable = true;
        }
        existing.status = at.status;
        existing.progress = at.progress || 0;
        existing.transferredBytes = at.transferredBytes || 0;
        existing.totalBytes = at.totalBytes || 0;
        existing.speedBytesPerSecond = at.speedBytesPerSecond || 0;
        existing.currentFile = at.currentFile || "";
      } else {
        const created = {
          id: at.id,
          status: at.status,
          progress: at.progress || 0,
          transferredBytes: at.transferredBytes || 0,
          totalBytes: at.totalBytes || 0,
          speedBytesPerSecond: at.speedBytesPerSecond || 0,
          currentFile: at.currentFile || ""
        };
        liveTaskIndexMap.set(at.id, liveState.tasks.length);
        liveState.tasks.push(created);
        liveTaskMap.set(at.id, created);
        needFullTable = true;
      }
      pendingProgressIds.add(at.id);
    }

    syncActiveBadge(liveState.summary);

    if (shouldDeferMainRender()) {
      pendingSnapshotRender = true;
      return;
    }

    if (needFullTable) {
      scheduleRender();
    } else {
      scheduleProgressRender();
    }
  }

  async function fetchOssCredentials({ auto = false } = {}) {
    if (fetchingOssCred) return;
    fetchingOssCred = true;
    el.uploadOssFetchCredBtn.disabled = true;
    el.uploadOssFetchCredBtn.textContent = "获取凭据中...";
    setOssDialogStatus("正在向云端申请临时 OSS 凭据（仅获取授权凭据，不会上传文件）...");
    try {
      const snap = await apiJSON("/api/upload/oss/credentials", "POST", {});
      applySnapshot(snap);
      renderOssConfigDialog(snap);
      setOssDialogStatus("已获取并刷新完整 OSS 凭据（AccessKeyId / AccessKeySecret / SecurityToken）。");
    } catch (err) {
      const prefix = auto ? "未能自动获取 OSS 凭据：" : "";
      setOssDialogStatus(`${prefix}${err.message || "获取 OSS 凭据失败"}`, true);
    } finally {
      fetchingOssCred = false;
      el.uploadOssFetchCredBtn.textContent = "获取 / 刷新 OSS 凭据";
      renderOssConfigDialog(liveState);
    }
  }

  function renderCloudBar(snap) {
    const c = snap.cloud || {};
    const suppliers = c.policy?.suppliers || [];
    const supKey = suppliers.map((s) => `${s.name}:${s.abbr}`).join("|");
    if (supKey !== supplierKeyCache) {
      supplierKeyCache = supKey;
      const curVal = el.uploadAuthSupplier.value;
      el.uploadAuthSupplier.replaceChildren();
      const defOpt = document.createElement("option");
      defOpt.value = "";
      defOpt.textContent = "请选择所属供应商";
      el.uploadAuthSupplier.appendChild(defOpt);
      for (const sup of suppliers) {
        const opt = document.createElement("option");
        opt.value = sup.name;
        opt.textContent = `${sup.name}（${sup.abbr}）`;
        el.uploadAuthSupplier.appendChild(opt);
      }
      el.uploadAuthSupplier.value = curVal;
    }

    el.uploadCloudBadge.className = "badge";
    if (!c.configured) {
      el.uploadCloudBadge.classList.add("badge-warn");
      el.uploadCloudBadge.textContent = "未配置";
    } else if (c.loggedIn && !c.locked) {
      el.uploadCloudBadge.classList.add("badge-ok");
      el.uploadCloudBadge.textContent = c.policy?.automaticAcceptance ? "在线 · 自动验收" : "云端已连接";
    } else if (c.online) {
      el.uploadCloudBadge.classList.add("badge-warn");
      el.uploadCloudBadge.textContent = c.loggedIn ? "已锁定" : "待登录";
    } else {
      el.uploadCloudBadge.classList.add("badge-err");
      el.uploadCloudBadge.textContent = "离线";
    }

    if (c.loggedIn && c.session) {
      el.uploadAccountName.textContent = `${c.session.username}（${c.session.supplier || "-"}）`;
      el.uploadCloudMeta.textContent = `客户端 ${c.appVersion || "1.2.19"} · 任务 ${c.tasksCount || 0} · 物品 ${c.itemsCount || 0}`;
      el.uploadAuthForm.hidden = true;
      el.uploadLogoutBtn.hidden = false;
      el.uploadViewOssBtn.hidden = false;
    } else {
      el.uploadAccountName.textContent = "未登录云端账号";
      el.uploadCloudMeta.textContent = c.lockReason || c.apiURL || "";
      el.uploadAuthForm.hidden = false;
      el.uploadLogoutBtn.hidden = true;
      el.uploadViewOssBtn.hidden = true;
      syncAuthFormMode();
    }

    const warnings = [];
    if (c.locked && c.loggedIn && c.lockReason) warnings.push(c.lockReason);
    if (c.connectionWarning) warnings.push(c.connectionWarning);
    if (c.syncError) warnings.push(c.syncError);
    if ((snap.summary?.activeCount || 0) > 0 && snap.summary?.networkWaitNotice) {
      warnings.push(snap.summary.networkWaitNotice);
    }
    if (Array.isArray(snap.library?.warnings) && snap.library.warnings.length > 0) {
      warnings.push(`目录提示：${snap.library.warnings[0]}${snap.library.warnings.length > 1 ? ` 等 ${snap.library.warnings.length} 条` : ""}`);
    }
    el.uploadWarnBanner.textContent = warnings.join(" | ");
    el.uploadWarnBanner.hidden = warnings.length === 0;
    renderTaskDirIssues(snap.library);
  }

  function renderTaskDirIssues(lib) {
    if (!el.uploadTaskDirIssuesBox || !el.uploadTaskDirIssuesList) return;
    const issues = Array.isArray(lib?.taskDirIssues) ? lib.taskDirIssues : [];
    const cacheKey = issues
      .map((i) => `${i.root || ""}|${i.taskDir || ""}|${i.reason || ""}|${i.suggested || ""}|${i.totalCount || 0}|${i.pendingCount || 0}`)
      .join("\n");
    if (cacheKey === taskDirIssuesKeyCache) return;
    taskDirIssuesKeyCache = cacheKey;

    if (issues.length === 0) {
      el.uploadTaskDirIssuesBox.hidden = true;
      el.uploadTaskDirIssuesList.replaceChildren();
      return;
    }
    const totalEps = issues.reduce((acc, i) => acc + (i.totalCount || 0), 0);
    const pendingEps = issues.reduce((acc, i) => acc + (i.pendingCount || 0), 0);
    if (el.uploadTaskDirIssuesTitle) {
      el.uploadTaskDirIssuesTitle.textContent = `检测到 ${issues.length} 个任务目录命名不规范（共 ${totalEps} 条，待质检 ${pendingEps} 条）`;
    }

    const frag = document.createDocumentFragment();
    for (const issue of issues) {
      const item = document.createElement("div");
      item.className = "upload-naming-issue-item";

      const main = document.createElement("div");
      main.className = "upload-naming-issue-main";

      const names = document.createElement("div");
      names.className = "upload-naming-issue-names";
      const bad = document.createElement("span");
      bad.className = "upload-naming-bad mono";
      bad.textContent = issue.taskDir;
      names.appendChild(bad);
      if (issue.suggested) {
        const arr = document.createElement("span");
        arr.className = "upload-naming-arrow";
        arr.textContent = "→ 建议改为";
        const good = document.createElement("span");
        good.className = "upload-naming-good mono";
        good.textContent = issue.suggested;
        names.append(arr, good);
      }

      const reason = document.createElement("div");
      reason.className = "upload-naming-issue-reason";
      reason.textContent = `${issue.reason} · 共 ${issue.totalCount || 0} 条（待质检 ${issue.pendingCount || 0} 条）`;
      main.append(names, reason);

      const actions = document.createElement("div");
      actions.className = "upload-naming-issue-actions";

      if (issue.suggested) {
        const copyBtn = document.createElement("button");
        copyBtn.type = "button";
        copyBtn.className = "btn btn-ghost btn-sm";
        copyBtn.dataset.namingCopy = issue.suggested;
        copyBtn.textContent = "复制建议名";
        actions.appendChild(copyBtn);
      }

      const filterBtn = document.createElement("button");
      filterBtn.type = "button";
      filterBtn.className = "btn btn-secondary btn-sm";
      filterBtn.dataset.namingFilter = issue.taskDir;
      filterBtn.textContent = "筛选定位";
      actions.appendChild(filterBtn);

      if (issue.root) {
        const openBtn = document.createElement("button");
        openBtn.type = "button";
        openBtn.className = "btn btn-secondary btn-sm";
        openBtn.dataset.namingOpenDir = issue.root;
        openBtn.title = `打开采集根目录 ${issue.root} 以便修改该任务文件夹名`;
        openBtn.textContent = "打开根目录";
        actions.appendChild(openBtn);
      }

      item.append(main, actions);
      frag.appendChild(item);
    }
    el.uploadTaskDirIssuesList.replaceChildren(frag);
    el.uploadTaskDirIssuesBox.hidden = false;
  }

  function renderOssConfigDialog(snap) {
    const ossCfg = snap?.ossConfig;
    const c = snap?.cloud || {};
    const cacheKey = ossCfg
      ? [
        ossCfg.loggedIn ? 1 : 0,
        c.locked ? 1 : 0,
        fetchingOssCred ? 1 : 0,
        c.session?.username || "",
        ossCfg.bucket || "",
        ossCfg.region || "",
        ossCfg.effectiveEndpoint || "",
        ossCfg.useInternalEndpoint ? 1 : 0,
        ossCfg.cloudApiUrl || "",
        ossCfg.supplier || "",
        ossCfg.supplierAbbr || "",
        ossCfg.automaticAcceptance ? 1 : 0,
        ossCfg.concurrency || 0,
        ossCfg.multipartThresholdBytes || 0,
        ossCfg.netWaitMinutes || 0,
        ossCfg.lastAuthorizedAt || "",
        ossCfg.lastEpisodeId || "",
        ossCfg.lastUploadId || "",
        ossCfg.lastPrefix || "",
        ossCfg.lastAccessKeyId || "",
        ossCfg.lastAccessKeySecret || "",
        ossCfg.lastSecurityToken || ""
      ].join("|")
      : `none|${fetchingOssCred ? 1 : 0}`;
    if (cacheKey === ossConfigDialogKeyCache) {
      return;
    }
    ossConfigDialogKeyCache = cacheKey;

    el.uploadOssConfigBody.replaceChildren();
    if (!ossCfg || !ossCfg.loggedIn) {
      el.uploadOssFetchCredBtn.disabled = true;
      el.uploadOssCopyConfigBtn.disabled = true;
      const p = document.createElement("p");
      p.textContent = "当前尚未登录云端账号，请先登录后查看 OSS 上传配置与凭据。";
      el.uploadOssConfigBody.appendChild(p);
      return;
    }

    el.uploadOssFetchCredBtn.disabled = fetchingOssCred || Boolean(c.locked);
    el.uploadOssCopyConfigBtn.disabled = !ossCfg.lastAccessKeyId || !ossCfg.lastAccessKeySecret;

    const addSection = (title, entries) => {
      const sec = document.createElement("section");
      sec.className = "detail-card-group";
      const h3 = document.createElement("h3");
      h3.textContent = title;
      const dl = document.createElement("dl");
      dl.className = "detail-kv-grid";
      for (const [k, v] of entries) {
        const item = document.createElement("div");
        const dt = document.createElement("dt");
        dt.textContent = k;
        const dd = document.createElement("dd");
        dd.className = "mono";
        dd.textContent = v || "-";
        item.append(dt, dd);
        dl.appendChild(item);
      }
      sec.append(h3, dl);
      el.uploadOssConfigBody.appendChild(sec);
      return sec;
    };

    const credSec = document.createElement("section");
    credSec.className = "detail-card-group";
    const credTitle = document.createElement("h3");
    credTitle.textContent = "OSS 凭据（AccessKeyId / AccessKeySecret / SecurityToken）";
    credSec.appendChild(credTitle);

    if (!ossCfg.lastAccessKeyId) {
      const hint = document.createElement("p");
      hint.className = "dialog-hint";
      hint.textContent = "云端不提供静态 AK/SK，而是按合格数据包动态签发 STS 凭据；选择包含待传合格数据的目录后点击下方「获取 / 刷新 OSS 凭据」或开始上传即可立即显示完整凭据。";
      credSec.appendChild(hint);
    }

    const credList = document.createElement("div");
    credList.className = "oss-cred-list";
    const credEntries = [
      ["AccessKeyId (AK)", ossCfg.lastAccessKeyId || ""],
      ["AccessKeySecret (SK)", ossCfg.lastAccessKeySecret || ""],
      ["SecurityToken (STS)", ossCfg.lastSecurityToken || ""]
    ];
    for (const [label, rawVal] of credEntries) {
      const row = document.createElement("div");
      row.className = "oss-cred-row";
      const head = document.createElement("div");
      head.className = "oss-cred-head";
      const keySpan = document.createElement("span");
      keySpan.textContent = label;
      head.appendChild(keySpan);
      if (rawVal) {
        const copyBtn = document.createElement("button");
        copyBtn.type = "button";
        copyBtn.className = "btn btn-ghost btn-sm";
        copyBtn.dataset.ossCopy = rawVal;
        copyBtn.textContent = "复制";
        head.appendChild(copyBtn);
      }
      const valBox = document.createElement("div");
      valBox.className = rawVal ? "oss-cred-value mono" : "oss-cred-value mono is-empty";
      valBox.textContent = rawVal || "暂未获取";
      row.append(head, valBox);
      credList.appendChild(row);
    }
    credSec.appendChild(credList);

    const metaGrid = document.createElement("dl");
    metaGrid.className = "detail-kv-grid oss-cred-meta";
    for (const [k, v] of [
      ["授权时间", ossCfg.lastAuthorizedAt || "-"],
      ["授权来源条目", ossCfg.lastEpisodeId || "-"],
      ["Upload ID", ossCfg.lastUploadId || "-"],
      ["授权对象前缀", ossCfg.lastPrefix || "-"]
    ]) {
      const item = document.createElement("div");
      const dt = document.createElement("dt");
      dt.textContent = k;
      const dd = document.createElement("dd");
      dd.className = "mono";
      dd.textContent = v || "-";
      item.append(dt, dd);
      metaGrid.appendChild(item);
    }
    credSec.appendChild(metaGrid);
    el.uploadOssConfigBody.appendChild(credSec);

    addSection("目标 OSS 存储与端点", [
      ["目标 Bucket", ossCfg.bucket],
      ["目标 Region", ossCfg.region],
      ["当前生效 Endpoint", `https://${ossCfg.effectiveEndpoint}`],
      ["网络模式", ossCfg.useInternalEndpoint ? "北京 OSS 内网" : "北京 OSS 公网"],
      ["公网 Endpoint", ossCfg.publicEndpoint],
      ["内网 Endpoint", ossCfg.internalEndpoint]
    ]);
    addSection("云端账号与授权策略", [
      ["云端接口地址", ossCfg.cloudApiUrl],
      ["登录账号", c.session?.username || "-"],
      ["所属供应商", ossCfg.supplier || "-"],
      ["供应商目录前缀 (abbr)", ossCfg.supplierAbbr || "未下发"],
      ["验收模式", ossCfg.automaticAcceptance ? "自动验收 (automatic)" : "人工质检 (manual)"],
      ["凭据模式", ossCfg.authMode]
    ]);
    addSection("并发与自适应分片策略", [
      ["同时上传数据包数", `${ossCfg.concurrency} 包`],
      ["分片阈值", formatBytes(ossCfg.multipartThresholdBytes || 16 * 1024 * 1024)],
      ["分片与并发分配规则", ossCfg.partAllocationRule || "< 16 MiB 直传；>= 16 MiB 采用 8 MiB 标准分片，按并发包数自动平摊总流数（单文件 1~12 路，总计约 24~32 路）"],
      ["断网等待上限", `${ossCfg.netWaitMinutes} 分钟`]
    ]);
  }

  function renderRootsList(lib) {
    const dirs = Array.isArray(lib?.directories) ? lib.directories : [];
    if (!el.uploadRootsList) return;
    const cacheKey = dirs
      .map((d) => `${d.path}|${d.name || ""}|${d.diskLabel || ""}|${d.scanning ? 1 : 0}|${d.count || 0}|${d.duplicates || 0}|${d.error || ""}`)
      .join("\n");
    if (cacheKey === rootsListKeyCache) return;
    rootsListKeyCache = cacheKey;

    if (dirs.length === 0) {
      el.uploadRootsList.hidden = true;
      el.uploadRootsList.replaceChildren();
      return;
    }
    const frag = document.createDocumentFragment();
    for (const dir of dirs) {
      const chip = document.createElement("div");
      chip.className = dir.error
        ? "upload-root-chip is-error"
        : (dir.scanning ? "upload-root-chip is-scanning" : "upload-root-chip");
      const diskPrefix = dir.diskLabel ? `[${dir.diskLabel}] ` : "";
      chip.title = dir.error
        ? `${diskPrefix}${dir.path}（${dir.error}）`
        : (dir.scanning ? `${diskPrefix}${dir.path}（正在顺序扫描…）` : `${diskPrefix}${dir.path}`);

      if (dir.diskLabel) {
        const diskEl = document.createElement("span");
        diskEl.className = "upload-root-chip-disk mono";
        diskEl.textContent = dir.diskLabel;
        chip.appendChild(diskEl);
      }

      const nameEl = document.createElement("span");
      nameEl.className = "upload-root-chip-path mono";
      nameEl.textContent = dir.path;
      chip.appendChild(nameEl);

      const metaEl = document.createElement("span");
      metaEl.className = "upload-root-chip-meta";
      if (dir.error) {
        metaEl.textContent = dir.error;
      } else if (dir.scanning) {
        metaEl.textContent = dir.count > 0 ? `扫描中 · ${dir.count} 条` : "扫描中…";
      } else {
        const dupPart = dir.duplicates > 0 ? ` · 去重 ${dir.duplicates}` : "";
        metaEl.textContent = `${dir.count || 0} 条${dupPart}`;
      }
      chip.appendChild(metaEl);

      const ejectBtn = document.createElement("button");
      ejectBtn.type = "button";
      ejectBtn.className = "upload-root-chip-eject";
      ejectBtn.dataset.ejectRoot = dir.path;
      ejectBtn.dataset.diskLabel = dir.diskLabel || dir.name || dir.path;
      ejectBtn.title = `停止该盘任务并安全卸载磁盘 ${dir.diskLabel || dir.path}`;
      ejectBtn.setAttribute("aria-label", `安全退出磁盘 ${dir.diskLabel || dir.path}`);
      ejectBtn.textContent = "安全退出";
      chip.appendChild(ejectBtn);

      const rmBtn = document.createElement("button");
      rmBtn.type = "button";
      rmBtn.className = "upload-root-chip-remove";
      rmBtn.dataset.removeRoot = dir.path;
      rmBtn.title = `仅从列表移除目录 ${dir.path}（不卸载磁盘）`;
      rmBtn.setAttribute("aria-label", `移除目录 ${dir.name || dir.path}`);
      rmBtn.textContent = "×";
      chip.appendChild(rmBtn);

      frag.appendChild(chip);
    }
    if (dirs.length > 1) {
      const ejectAllBtn = document.createElement("button");
      ejectAllBtn.type = "button";
      ejectAllBtn.className = "upload-roots-eject-all";
      ejectAllBtn.dataset.ejectAll = "1";
      ejectAllBtn.title = "停止全部任务并一键安全卸载所有已挂载磁盘";
      ejectAllBtn.textContent = "一键退出全部";
      frag.appendChild(ejectAllBtn);
    }
    el.uploadRootsList.replaceChildren(frag);
    el.uploadRootsList.hidden = false;
  }

  function renderProgressAndKPIs(snap) {
    const lib = snap.library || {};
    const sum = snap.summary || {};
    const c = snap.cloud || {};
    const dirs = Array.isArray(lib.directories) ? lib.directories : [];
    const hasRoots = dirs.length > 0 || Boolean(lib.root);

    renderRootsList(lib);

    if (dirs.length > 1) {
      el.uploadRootNote.textContent = `已挂载 ${dirs.length} 个目录（跨盘去重 · 轮询调度）`;
      el.uploadRootNote.title = dirs.map((d) => d.path).join("\n");
    } else if (dirs.length === 1) {
      el.uploadRootNote.textContent = dirs[0].path;
      el.uploadRootNote.title = dirs[0].path;
    } else {
      el.uploadRootNote.textContent = lib.root || "尚未选择目录";
      el.uploadRootNote.title = lib.root || "";
    }
    const scanProg = snap.scanProgress;
    const isScanning = Boolean(scanProg?.active);
    const pendingQcCount = cachedPendingQcCount;
    const qcInspectableCount = cachedQcInspectableCount;
    el.uploadChooseRootBtn.disabled = scanningRoots || isScanning;
    el.uploadRefreshLibBtn.disabled = !hasRoots || scanningRoots || isScanning;
    if (el.uploadOpenQcBtn) {
      el.uploadOpenQcBtn.disabled = !hasRoots || isScanning || qcInspectableCount === 0;
    }
    if (el.uploadQcPendingBadge) {
      el.uploadQcPendingBadge.hidden = pendingQcCount <= 0;
      setText(el.uploadQcPendingBadge, pendingQcCount);
    }
    el.uploadCheckOnlyBtn.disabled = !hasRoots || !c.loggedIn || c.locked || isScanning;
    el.uploadReconcileBtn.disabled = !hasRoots || !c.loggedIn || c.locked || isScanning;
    const failedCount = countRetryableFailed();
    if (el.uploadRetryFailedBtn) {
      el.uploadRetryFailedBtn.hidden = failedCount <= 0 && !retryingFailedBatch;
      el.uploadRetryFailedBtn.disabled = retryingFailedBatch || !hasRoots || !c.loggedIn || c.locked || isScanning || failedCount <= 0;
    }
    if (el.uploadRetryFailedBadge) {
      setText(el.uploadRetryFailedBadge, failedCount);
    }
    const isPaused = Boolean(snap.paused);
    const isPauseDraining = Boolean(isPaused && snap.pauseDraining);
    const activeCount = sum.activeCount || 0;
    const queuedCount = sum.queuedCount || 0;
    if (el.uploadPauseAfterActiveBtn) {
      if (isPauseDraining) {
        el.uploadPauseAfterActiveBtn.hidden = false;
        el.uploadPauseAfterActiveBtn.disabled = false;
        el.uploadPauseAfterActiveBtn.textContent = "立即暂停";
        el.uploadPauseAfterActiveBtn.title = "不再等待，立即中止当前在途上传并保留断点";
      } else if (!isPaused && activeCount > 0) {
        el.uploadPauseAfterActiveBtn.hidden = false;
        el.uploadPauseAfterActiveBtn.disabled = false;
        el.uploadPauseAfterActiveBtn.textContent = "传完暂停";
        el.uploadPauseAfterActiveBtn.title = "停止派发新任务，等待当前正在上传中的任务完成后自动暂停";
      } else {
        el.uploadPauseAfterActiveBtn.hidden = true;
      }
    }
    el.uploadPauseResumeBtn.disabled = !isPaused && !hasRoots && activeCount === 0 && queuedCount === 0;
    el.uploadPauseResumeBtn.textContent = isPaused ? "继续上传" : (activeCount > 0 ? "立即暂停" : "暂停上传");
    el.uploadPauseResumeBtn.title = isPauseDraining
      ? "取消等待暂停并恢复后续上传调度"
      : (isPaused ? "恢复全局上传调度" : "立即中止当前在途上传并保留断点");

    if (!progressBoxEl) {
      progressBoxEl = el.uploadTotalProgress.closest(".upload-progress-box");
    }
    const progressBox = progressBoxEl;
    const hasActiveTransfer = (sum.activeCount || 0) > 0 || (sum.queuedCount || 0) > 0;
    if (isScanning && !hasActiveTransfer) {
      const total = scanProg.totalCount || 0;
      const scanned = scanProg.scannedCount || 0;
      if (progressBox) {
        progressBox.classList.toggle("is-paused", false);
        progressBox.classList.toggle("is-active", true);
        progressBox.classList.toggle("is-done", false);
        progressBox.classList.toggle("is-idle", false);
      }
      const disks = Array.isArray(scanProg.disks) ? scanProg.disks : [];
      const diskSummary = disks.length > 0
        ? disks.map((d) => {
          const label = d.diskLabel || d.diskKey || "磁盘";
          if (d.done) return `${label} 完成(${d.totalCount || 0})`;
          if (d.phase === "reading" && d.totalCount > 0) return `${label} ${d.scannedCount || 0}/${d.totalCount}`;
          return `${label} 发现 ${d.totalCount || 0}`;
        }).join(" · ")
        : "";
      const rootCountPart = scanProg.totalRoots > 1
        ? `（已完成 ${scanProg.completedRoots || 0}/${scanProg.totalRoots} 个目录）`
        : "";
      const modeTip = disks.length > 1
        ? `按 ${disks.length} 块磁盘分别单线程顺序扫描（缓存优先）`
        : "单线程顺序读取质检标记、回执与时长（缓存优先）";

      if (scanProg.phase === "reading" && total > 0) {
        const ratio = Math.max(0, Math.min(1, scanned / total));
        el.uploadTotalProgress.value = ratio;
        el.uploadProgressLabel.textContent = `正在顺序读取目录与时长${rootCountPart}`;
        el.uploadProgressStats.textContent = `${(ratio * 100).toFixed(1)}% · ${scanned} / ${total} 条`;
        el.uploadQueueDetail.textContent = diskSummary || (scanProg.currentTask
          ? `当前任务：${scanProg.currentTask}`
          : (scanProg.root || "正在解析 MCAP 时长与质检状态"));
        el.uploadTuneDetail.textContent = modeTip;
      } else {
        el.uploadTotalProgress.removeAttribute("value");
        el.uploadProgressLabel.textContent = `正在扫描目录结构…${rootCountPart}`;
        el.uploadProgressStats.textContent = total > 0 ? `已发现 ${total} 条` : "正在遍历目录";
        el.uploadQueueDetail.textContent = diskSummary || (scanProg.currentTask
          ? `当前任务：${scanProg.currentTask}`
          : (scanProg.root || "正在查找 FIN.mcap"));
        el.uploadTuneDetail.textContent = disks.length > 1
          ? `按 ${disks.length} 块磁盘分别单线程顺序枚举目录`
          : "单线程顺序枚举任务目录中";
      }
    } else {
      const pct = ((sum.liveProgress || 0) * 100).toFixed(1);
      el.uploadTotalProgress.value = sum.liveProgress || 0;
      el.uploadProgressStats.textContent = `${pct}% · ${formatBytes(sum.transferredBytes || 0)} / ${formatBytes(sum.totalBatchBytes || 0)}`;
      const isAllDone = sum.passCount > 0 && sum.uploadedCount === sum.passCount && (sum.activeCount || 0) === 0;
      const isActive = (!isPaused || isPauseDraining) && hasActiveTransfer;
      const isIdle = !isPaused && !isActive && !isAllDone && (sum.retryingCount || 0) === 0 && (sum.transferredBytes || 0) === 0;
      if (progressBox) {
        progressBox.classList.toggle("is-paused", isPaused && !isPauseDraining);
        progressBox.classList.toggle("is-draining", isPauseDraining);
        progressBox.classList.toggle("is-active", isActive && !isPauseDraining);
        progressBox.classList.toggle("is-done", !isPaused && isAllDone);
        progressBox.classList.toggle("is-idle", isIdle);
      }
      const etaText = formatETA(sum.etaSeconds);
      const finishClock = sum.etaSeconds > 0 ? formatFinishClock(sum.etaFinishUnixMs) : "";
      if (isPauseDraining) {
        el.uploadProgressLabel.textContent = `等待当前 ${sum.activeCount || 0} 条上传结束后暂停…`;
        el.uploadProgressLabel.title = "已停止派发新任务，当前在途上传完成后将自动暂停";
      } else if (isPaused) {
        el.uploadProgressLabel.textContent = "上传已全局暂停";
        el.uploadProgressLabel.title = "";
      } else if ((sum.activeCount || 0) > 0 && sum.networkWaitNotice) {
        el.uploadProgressLabel.textContent = "网络中断，等待恢复…";
        el.uploadProgressLabel.title = sum.networkWaitNotice;
      } else if ((sum.activeCount || 0) > 0) {
        if (etaText !== "-") {
          el.uploadProgressLabel.textContent = finishClock
            ? `剩余约 ${etaText} · 预计 ${finishClock} 完成`
            : `剩余约 ${etaText}`;
          el.uploadProgressLabel.title = sum.remainingBytes > 0
            ? `剩余待传 ${formatBytes(sum.remainingBytes)}`
            : "";
        } else {
          el.uploadProgressLabel.textContent = "正在并发上传 · 正在估算剩余时间…";
          el.uploadProgressLabel.title = "";
        }
      } else if ((sum.queuedCount || 0) > 0) {
        el.uploadProgressLabel.textContent = "队列等待调度";
        el.uploadProgressLabel.title = "";
      } else if (isAllDone) {
        el.uploadProgressLabel.textContent = "当前目录合格数据已全部上传";
        el.uploadProgressLabel.title = "";
      } else {
        el.uploadProgressLabel.textContent = "等待任务";
        el.uploadProgressLabel.title = "";
      }

      el.uploadQueueDetail.textContent = `活跃 ${sum.activeCount || 0} · 等待 ${sum.queuedCount || 0} · 暂停或重试 ${sum.retryingCount || 0}`;
      const baseSlotInfo = sum.fileSlotLimit > 0 ? `文件槽 ${sum.activeFileSlots || 0}/${sum.fileSlotLimit}` : `包并发 ${snap.settings?.concurrency || 4}`;
      const slotInfo = snap.batchQcActive ? `批量质检单条上传 · ${baseSlotInfo}` : baseSlotInfo;
      el.uploadTuneDetail.textContent = sum.partSummary ? `${slotInfo} · ${sum.partSummary}` : `${slotInfo} · 8 MiB 分片 · 自动流数（约 24~32 路）`;
    }

    setText(el.upKpiPassDuration, formatSecHMS(sum.passDurationSeconds));
    setText(el.upKpiPassSub, `${sum.passCount || 0} 条合格`);
    setText(el.upKpiUploadedDuration, formatSecHMS(sum.uploadedDurationSeconds));
    setText(el.upKpiUploadedSub, `${sum.uploadedCount || 0} 条已完成`);
    setText(el.upKpiPendingDuration, formatSecHMS(sum.pendingUploadDuration));
    setText(el.upKpiPendingSub, `${Math.max(0, (sum.passCount || 0) - (sum.uploadedCount || 0))} 条待传`);

    const mbPerSec = (sum.speedBytesPerSecond || 0) / (1024 * 1024);
    setText(el.upKpiSpeed, `${mbPerSec.toFixed(2)} MB/s`);
    const speedEta = formatETA(sum.etaSeconds);
    setText(el.upKpiSpeedSub, `${(sum.speedMbps || 0).toFixed(1)} Mbps · 剩余 ${speedEta}`);

    const cloudSec = c.statistics?.totalPassDurationSeconds ?? c.session?.totalPassDurationSeconds ?? 0;
    setText(el.upKpiCloudDuration, formatSecHMS(cloudSec));
    setText(el.upKpiCloudSub, c.session ? `${c.session.username} 累计合格` : "登录后同步");
  }

  function scheduleRender() {
    if (renderPending) return;
    renderPending = true;
    requestAnimationFrame(() => {
      renderPending = false;
      pendingProgressIds.clear();
      if (!liveState || document.hidden) {
        if (document.hidden && liveState) {
          pendingSnapshotRender = true;
        }
        return;
      }
      renderCloudBar(liveState);
      renderProgressAndKPIs(liveState);
      if (el.uploadOssConfigDialog.open) {
        renderOssConfigDialog(liveState);
      }
      renderTable();
    });
  }

  function scheduleProgressRender() {
    if (renderPending || progressRenderPending) return;
    progressRenderPending = true;
    requestAnimationFrame(() => {
      progressRenderPending = false;
      if (renderPending || !liveState || document.hidden) {
        if (document.hidden && liveState) {
          pendingSnapshotRender = true;
        }
        return;
      }
      renderProgressAndKPIs(liveState);
      if (pendingProgressIds.size > 0) {
        for (const id of pendingProgressIds) {
          const cached = rowCache.get(id);
          const task = liveTaskMap.get(id);
          if (!cached || !task) continue;
          const liveSig = computeRowLiveSig(task);
          if (cached.liveSig !== liveSig) {
            patchEpisodeRowLive(cached, task);
            cached.liveSig = liveSig;
          }
        }
        pendingProgressIds.clear();
      }
    });
  }

  function classifyRow(ep, task) {
    if (ep.Status === "fail" || ep.status === "fail") return "fail";
    if (ep.status === "pending") return "pending";
    if (ep.uploaded) return "done";
    if (task && ["preparing", "uploading", "verifying", "queued"].includes(task.status)) return "active";
    if (task && ["error", "paused"].includes(task.status)) return "error";
    if (ep.error) return "error";
    return "todo";
  }

  function computeRowStructSig(ep, task, canAct, rootTag) {
    const taskStruct = task
      ? `${task.status}|${task.error || ""}|${task.recoveryNote || ""}`
      : "";
    const namingIssue = taskDirIssueMap.get(extractTaskDirFromEpisodeId(ep.id));
    const namingSig = namingIssue ? `${namingIssue.reason}|${namingIssue.suggested || ""}` : "";
    return `${ep.id}|${ep.fileName || ""}|${rootTag}|${ep.status}|${ep.durationSeconds || 0}|${ep.size || 0}|${ep.inspectionStartedAt || ""}|${ep.inspectionEndedAt || ""}|${ep.uploaded ? 1 : 0}|${ep.pgSynced ? 1 : 0}|${ep.pgSyncedAt || ""}|${ep.error || ""}|${ep.directory || ""}|${canAct ? 1 : 0}|${namingSig}|${taskStruct}`;
  }

  function computeRowLiveSig(task) {
    if (!task || (task.status !== "uploading" && task.status !== "verifying")) {
      return "";
    }
    return `${Math.round((task.progress || 0) * 1000)}|${Math.round((task.speedBytesPerSecond || 0) / 10240)}|${task.currentFile || ""}`;
  }

  function patchEpisodeRowLive(entry, task) {
    if (!entry || !entry.metricEl || !entry.fillEl || !task) return;
    const ratio = Math.max(0, Math.min(1, task.progress || 0));
    const pct = (ratio * 100).toFixed(1);
    const spd = task.speedBytesPerSecond > 0 ? ` · ${(task.speedBytesPerSecond / (1024 * 1024)).toFixed(2)} MB/s` : "";
    setText(entry.metricEl, `${pct}%${spd}`);
    const scaleVal = `scaleX(${ratio.toFixed(4)})`;
    if (entry.fillEl.style.transform !== scaleVal) {
      entry.fillEl.style.transform = scaleVal;
    }
    if (entry.curFileEl) {
      const curFile = task.currentFile || "";
      entry.curFileEl.hidden = !curFile;
      if (curFile) {
        setText(entry.curFileEl, curFile);
        if (entry.curFileEl.title !== curFile) {
          entry.curFileEl.title = curFile;
        }
      }
    }
  }

  function formatInspectionTime(isoStr) {
    const raw = String(isoStr || "").trim();
    if (!raw) return "-";
    const d = new Date(raw);
    if (Number.isNaN(d.getTime())) return raw;
    const pad = (n) => String(n).padStart(2, "0");
    return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
  }

  function buildEpisodeRow(ep, task, canAct, rootTag) {
    const tr = document.createElement("tr");
    let metricEl = null;
    let fillEl = null;
    let curFileEl = null;

    const cID = createTableCell(tr, "数据目录", "upload-col-id");
    const idRow = document.createElement("div");
    idRow.className = "upload-ep-id-row";
    const idLine = document.createElement("div");
    idLine.className = "upload-ep-id mono";
    idLine.textContent = ep.id;
    idLine.title = ep.id;
    idRow.appendChild(idLine);
    const namingIssue = taskDirIssueMap.get(extractTaskDirFromEpisodeId(ep.id));
    if (namingIssue) {
      const warnBadge = document.createElement("span");
      warnBadge.className = "upload-naming-row-badge";
      warnBadge.textContent = "命名异常";
      warnBadge.title = namingIssue.suggested
        ? `${namingIssue.reason}（建议改为 ${namingIssue.suggested}）`
        : namingIssue.reason;
      idRow.appendChild(warnBadge);
    }
    cID.appendChild(idRow);
    if (ep.fileName || rootTag) {
      const sub = document.createElement("div");
      sub.className = "upload-row-sub upload-ep-file mono";
      sub.textContent = `${rootTag}${ep.fileName || ""}`;
      sub.title = ep.root ? `${ep.root} · ${ep.fileName || ""}` : (ep.fileName || "");
      cID.appendChild(sub);
    }

    const cQC = createTableCell(tr, "质检", "upload-col-qc");
    const qcBadge = document.createElement("span");
    qcBadge.className = `badge ${ep.status === "pass" ? "badge-ok" : ep.status === "fail" ? "badge-err" : "badge-warn"}`;
    qcBadge.textContent = QC_LABELS[ep.status] || ep.status;
    cQC.appendChild(qcBadge);

    const cDur = createTableCell(tr, "采集时长", "mono tabular upload-col-num");
    cDur.textContent = formatSecHMS(ep.durationSeconds);

    const cSize = createTableCell(tr, "大小", "mono tabular upload-col-num");
    cSize.textContent = formatBytes(ep.size || 0);

    const cInspTime = createTableCell(tr, "质检时间", "upload-col-insp-time mono tabular");
    const startedText = formatInspectionTime(ep.inspectionStartedAt);
    const endedText = formatInspectionTime(ep.inspectionEndedAt);
    if (startedText === "-" && endedText === "-") {
      cInspTime.textContent = "-";
    } else {
      const startLine = document.createElement("div");
      startLine.className = "upload-row-time-line";
      startLine.textContent = `起 ${startedText}`;
      const endLine = document.createElement("div");
      endLine.className = "upload-row-time-line";
      endLine.textContent = `止 ${endedText}`;
      cInspTime.append(startLine, endLine);
      cInspTime.title = `质检开始：${ep.inspectionStartedAt || "-"}\n质检结束：${ep.inspectionEndedAt || "-"}`;
    }

    const cStatus = createTableCell(tr, "上传状态", "upload-col-status");
    const showTaskStatus = Boolean(
      task &&
      ep.status !== "fail" &&
      !(ep.status === "pending" && task.status === "cancelled") &&
      !(task.status === "cancelled" && !(task.transferredBytes > 0))
    );
    if (ep.uploaded) {
      const okBadge = document.createElement("span");
      okBadge.className = "badge badge-ok upload-uploaded-badge";
      okBadge.textContent = "已上传";

      const pgMark = document.createElement("span");
      if (ep.pgSynced) {
        pgMark.className = "upload-pg-corner is-pg-synced";
        pgMark.textContent = "✓";
        const syncedTime = formatInspectionTime(ep.pgSyncedAt);
        const tip = syncedTime !== "-"
          ? `已上传 · 云端数据库已同步（${syncedTime}）`
          : "已上传 · 云端数据库已同步";
        okBadge.title = tip;
        pgMark.title = tip;
        pgMark.setAttribute("aria-label", "云端数据库已同步");
      } else {
        pgMark.className = "upload-pg-corner is-pg-pending";
        pgMark.textContent = "…";
        const tip = "已上传 · 云端数据库待同步";
        okBadge.title = tip;
        pgMark.title = tip;
        pgMark.setAttribute("aria-label", "云端数据库待同步");
      }
      okBadge.appendChild(pgMark);
      cStatus.appendChild(okBadge);
    } else if (ep.error) {
      const errSpan = document.createElement("span");
      errSpan.className = "upload-row-err";
      errSpan.textContent = ep.error;
      cStatus.appendChild(errSpan);
    } else if (showTaskStatus) {
      const stWrap = document.createElement("div");
      stWrap.className = "upload-row-status";
      const head = document.createElement("div");
      head.className = "upload-row-status-head";
      const badge = document.createElement("span");
      const badgeTone = task.status === "error"
        ? "badge-err"
        : task.status === "completed"
          ? "badge-ok"
          : (task.status === "uploading" || task.status === "verifying" || task.status === "preparing")
            ? "badge-info"
            : task.status === "queued"
              ? "badge-warn"
              : "badge-muted";
      badge.className = `badge ${badgeTone}`;
      badge.textContent = UPLOAD_STATUS_LABELS[task.status] || task.status;
      head.appendChild(badge);

      if (task.status === "uploading" || task.status === "verifying") {
        metricEl = document.createElement("span");
        metricEl.className = "mono tabular upload-row-metric";
        head.appendChild(metricEl);
        stWrap.appendChild(head);

        const track = document.createElement("div");
        track.className = "upload-row-progress";
        fillEl = document.createElement("div");
        fillEl.className = "upload-row-progress-fill";
        track.appendChild(fillEl);
        stWrap.appendChild(track);

        curFileEl = document.createElement("div");
        curFileEl.className = "upload-row-sub upload-ep-file mono";
        stWrap.appendChild(curFileEl);
        patchEpisodeRowLive({ metricEl, fillEl, curFileEl }, task);
      } else {
        stWrap.appendChild(head);
        if (task.error) {
          const msg = document.createElement("div");
          msg.className = "upload-row-err";
          msg.textContent = task.error;
          stWrap.appendChild(msg);
        } else if (task.recoveryNote) {
          const note = document.createElement("div");
          note.className = "upload-row-sub";
          note.textContent = task.recoveryNote;
          stWrap.appendChild(note);
        }
      }
      cStatus.appendChild(stWrap);
    } else {
      const span = document.createElement("span");
      span.className = "upload-row-sub";
      const automatic = Boolean(liveState?.cloud?.policy?.automaticAcceptance);
      if (ep.status === "fail") {
        span.textContent = "不合格 · 不上传";
      } else if (ep.status === "pass") {
        span.textContent = "等待上传";
      } else {
        span.textContent = automatic ? "等待校验" : "待质检";
      }
      cStatus.appendChild(span);
    }

    const cAct = createTableCell(tr, "操作", "actions-cell upload-col-actions");
    const actGroup = document.createElement("div");
    actGroup.className = "upload-actions-group";
    const isReserved = Boolean(task && ["queued", "preparing", "uploading", "verifying"].includes(task.status));

    if (!ep.error && ep.fileName) {
      const playBtn = document.createElement("button");
      playBtn.type = "button";
      playBtn.className = "action-btn";
      playBtn.dataset.upAction = "play-left";
      playBtn.dataset.upId = ep.id;
      playBtn.dataset.upPath = ep.directory;
      playBtn.dataset.upFile = ep.fileName;
      playBtn.title = "播放左眼视频";
      playBtn.textContent = "左眼";
      actGroup.appendChild(playBtn);
    }

    if (!ep.uploaded && !ep.error && !isReserved) {
      if (ep.status !== "pass") {
        const passBtn = document.createElement("button");
        passBtn.type = "button";
        passBtn.className = "action-btn action-btn-pass";
        passBtn.dataset.upAction = "qc-pass";
        passBtn.dataset.upId = ep.id;
        passBtn.textContent = "合格";
        actGroup.appendChild(passBtn);
      }
      if (ep.status !== "fail") {
        const failBtn = document.createElement("button");
        failBtn.type = "button";
        failBtn.className = "action-btn action-btn-fail";
        failBtn.dataset.upAction = "qc-fail";
        failBtn.dataset.upId = ep.id;
        failBtn.textContent = "不合格";
        actGroup.appendChild(failBtn);
      }
      if (ep.status === "pass" || ep.status === "fail") {
        const undoBtn = document.createElement("button");
        undoBtn.type = "button";
        undoBtn.className = "action-btn";
        undoBtn.dataset.upAction = "qc-undo";
        undoBtn.dataset.upId = ep.id;
        undoBtn.title = "撤销此条并重新质检（不合格归档将移回原目录）";
        undoBtn.textContent = "重新质检";
        actGroup.appendChild(undoBtn);
      }
    }

    if (!ep.uploaded && !ep.error && ep.status === "pass") {
      if (task && ["queued", "preparing", "uploading"].includes(task.status)) {
        const cancelBtn = document.createElement("button");
        cancelBtn.type = "button";
        cancelBtn.className = "action-btn action-btn-danger";
        cancelBtn.dataset.upAction = "cancel";
        cancelBtn.dataset.upId = ep.id;
        cancelBtn.textContent = "撤销";
        actGroup.appendChild(cancelBtn);
      } else {
        const actBtn = document.createElement("button");
        actBtn.type = "button";
        actBtn.className = "action-btn action-btn-primary";
        actBtn.disabled = !canAct;
        actBtn.dataset.upAction = task?.status === "error" || task?.status === "paused" ? "retry" : "enqueue";
        actBtn.dataset.upId = ep.id;
        actBtn.textContent = task?.status === "error" || task?.status === "paused" ? "重试" : "上传";
        actGroup.appendChild(actBtn);
      }
    }
    const openBtn = document.createElement("button");
    openBtn.type = "button";
    openBtn.className = "action-btn";
    openBtn.dataset.upAction = "open";
    openBtn.dataset.upPath = ep.directory;
    openBtn.textContent = "打开目录";
    actGroup.appendChild(openBtn);
    cAct.appendChild(actGroup);

    return { tr, metricEl, fillEl, curFileEl };
  }

  function pruneRowCache(episodes) {
    if (rowCache.size <= episodes.length) return;
    const validIds = new Set(episodes.map((ep) => ep.id));
    for (const id of rowCache.keys()) {
      if (!validIds.has(id)) {
        rowCache.delete(id);
      }
    }
  }

  function renderTable() {
    if (!liveState) return;
    const renderVersion = ++tableRenderVersion;
    const episodes = liveState.library?.episodes || [];
    const taskMap = liveTaskMap;

    const counts = { all: episodes.length, todo: 0, active: 0, done: 0, error: 0, pending: 0, fail: 0 };
    const filtered = [];
    for (const ep of episodes) {
      const task = taskMap.get(ep.id);
      const cls = classifyRow(ep, task);
      counts[cls]++;
      if (filterMode !== "all" && cls !== filterMode) continue;
      if (keyword) {
        const hay = `${ep.id} ${ep.fileName || ""} ${task?.error || ""} ${ep.error || ""}`.toLowerCase();
        if (!hay.includes(keyword)) continue;
      }
      filtered.push({ ep, task, cls });
    }

    // 在「上传中」与「全部」视图下，将真正处于活跃传输态（cls === "active"）的正在上传/校验/准备中条目稳定置顶（O(N) 分桶，同状态保持原有顺序）
    if ((filterMode === "active" || filterMode === "all") && filtered.length > 1) {
      const uploadingRows = [];
      const verifyingRows = [];
      const preparingRows = [];
      const otherRows = [];
      for (const item of filtered) {
        if (item.cls === "active") {
          const st = item.task?.status;
          if (st === "uploading") {
            uploadingRows.push(item);
            continue;
          }
          if (st === "verifying") {
            verifyingRows.push(item);
            continue;
          }
          if (st === "preparing") {
            preparingRows.push(item);
            continue;
          }
        }
        otherRows.push(item);
      }
      if (uploadingRows.length + verifyingRows.length + preparingRows.length > 0) {
        filtered.length = 0;
        filtered.push(...uploadingRows, ...verifyingRows, ...preparingRows, ...otherRows);
      }
    }

    setText(el.upCountAll, counts.all);
    setText(el.upCountTodo, counts.todo);
    setText(el.upCountActive, counts.active);
    setText(el.upCountDone, counts.done);
    setText(el.upCountErr, counts.error);
    setText(el.upCountPending, counts.pending);
    setText(el.upCountFail, counts.fail);
    setText(el.uploadTableHeading, `数据列表（显示 ${filtered.length} / 共 ${episodes.length} 条）`);

    if (episodes.length === 0) {
      rowCache.clear();
      renderedOrder = [];
      const empty = document.createElement("div");
      empty.className = "empty-state";
      const p = document.createElement("p");
      p.textContent = liveState.library?.root
        ? "当前目录下未发现包含 FIN.mcap 的两级任务/数据目录。"
        : "请先登录 MCAP Inspector 云端账号并点击「选择上传目录」打开采集根目录。";
      empty.appendChild(p);
      el.uploadTableContainer.replaceChildren(empty);
      return;
    }

    let wrap = el.uploadTableContainer.querySelector(".upload-table-wrapper");
    let tbody = wrap?.querySelector("tbody");
    if (!wrap || !tbody) {
      renderedOrder = [];
      wrap = document.createElement("div");
      wrap.className = "table-wrapper upload-table-wrapper";
      wrap.tabIndex = 0;
      wrap.setAttribute("role", "region");
      wrap.setAttribute("aria-labelledby", "uploadTableHeading");
      const table = document.createElement("table");
      table.className = "result-table upload-data-table";

      const colgroup = document.createElement("colgroup");
      for (const colClass of [
        "col-up-id",
        "col-up-qc",
        "col-up-dur",
        "col-up-size",
        "col-up-insp-time",
        "col-up-status",
        "col-up-actions"
      ]) {
        const col = document.createElement("col");
        col.className = colClass;
        colgroup.appendChild(col);
      }
      table.appendChild(colgroup);

      const thead = document.createElement("thead");
      const hr = document.createElement("tr");
      for (const [label, cls] of [
        ["数据目录 (task/uuid)", ""],
        ["质检", "center-col"],
        ["采集时长", "num-col"],
        ["大小", "num-col"],
        ["质检开始 / 结束时间", ""],
        ["上传状态与进度", ""],
        ["操作", "center-col"]
      ]) {
        hr.appendChild(createPlainHeaderCell(label, cls));
      }
      thead.appendChild(hr);
      table.appendChild(thead);

      tbody = document.createElement("tbody");
      table.appendChild(tbody);
      wrap.appendChild(table);
      el.uploadTableContainer.replaceChildren(wrap);
    }

    const canAct = Boolean(liveState.cloud?.loggedIn && !liveState.cloud?.locked);
    const multiRoots = (liveState.library?.directories?.length || 0) > 1;
    const rootNameMap = multiRoots
      ? new Map((liveState.library?.directories || []).map((d) => [d.path, d.name || d.path]))
      : null;

    let sameOrder = renderedOrder.length === filtered.length;
    if (sameOrder) {
      for (let i = 0; i < filtered.length; i++) {
        if (renderedOrder[i] !== filtered[i].ep.id) {
          sameOrder = false;
          break;
        }
      }
    }

    const getRootTag = (ep) => (multiRoots && ep.root ? `[${rootNameMap.get(ep.root) || ep.root}] ` : "");

    if (sameOrder) {
      let rebuiltCount = 0;
      const runSameOrderFrom = async (startIndex) => {
        for (let i = startIndex; i < filtered.length; i++) {
          const { ep } = filtered[i];
          const task = liveTaskMap.get(ep.id);
          const rootTag = getRootTag(ep);
          const structSig = computeRowStructSig(ep, task, canAct, rootTag);
          const liveSig = computeRowLiveSig(task);
          const cached = rowCache.get(ep.id);
          if (cached && cached.structSig === structSig) {
            if (cached.liveSig !== liveSig) {
              patchEpisodeRowLive(cached, task);
              cached.liveSig = liveSig;
            }
            continue;
          }
          const built = buildEpisodeRow(ep, task, canAct, rootTag);
          if (cached?.tr?.parentNode === tbody) {
            cached.tr.replaceWith(built.tr);
          } else if (tbody.isConnected) {
            tbody.appendChild(built.tr);
          }
          rowCache.set(ep.id, { ...built, structSig, liveSig });
          rebuiltCount += 1;
          if (rebuiltCount % UPLOAD_TABLE_BATCH_SIZE === 0 && i + 1 < filtered.length) {
            await yieldToMain();
            if (renderVersion !== tableRenderVersion || !tbody.isConnected) return;
          }
        }
        if (renderVersion === tableRenderVersion) {
          pruneRowCache(episodes);
        }
      };

      // 优先同步处理常规少量变更；仅当同序大规模重建（如登录/锁定态切换）时自动分批让出主线程。
      for (let i = 0; i < filtered.length; i++) {
        const { ep, task } = filtered[i];
        const rootTag = getRootTag(ep);
        const structSig = computeRowStructSig(ep, task, canAct, rootTag);
        const liveSig = computeRowLiveSig(task);
        const cached = rowCache.get(ep.id);
        if (cached && cached.structSig === structSig) {
          if (cached.liveSig !== liveSig) {
            patchEpisodeRowLive(cached, task);
            cached.liveSig = liveSig;
          }
          continue;
        }
        const built = buildEpisodeRow(ep, task, canAct, rootTag);
        if (cached?.tr?.parentNode === tbody) {
          cached.tr.replaceWith(built.tr);
        } else {
          tbody.appendChild(built.tr);
        }
        rowCache.set(ep.id, { ...built, structSig, liveSig });
        rebuiltCount += 1;
        if (rebuiltCount >= UPLOAD_TABLE_BATCH_SIZE && i + 1 < filtered.length) {
          void yieldToMain().then(() => {
            if (renderVersion !== tableRenderVersion || !tbody.isConnected) return;
            return runSameOrderFrom(i + 1);
          });
          return;
        }
      }
      pruneRowCache(episodes);
      return;
    }

    const nextOrder = new Array(filtered.length);
    const buildChunkFragment = (start, end) => {
      const frag = document.createDocumentFragment();
      for (let i = start; i < end; i++) {
        const { ep } = filtered[i];
        const task = liveTaskMap.get(ep.id);
        const rootTag = getRootTag(ep);
        const structSig = computeRowStructSig(ep, task, canAct, rootTag);
        const liveSig = computeRowLiveSig(task);
        let cached = rowCache.get(ep.id);
        if (!cached || cached.structSig !== structSig) {
          cached = { ...buildEpisodeRow(ep, task, canAct, rootTag), structSig, liveSig };
          rowCache.set(ep.id, cached);
        } else if (cached.liveSig !== liveSig) {
          patchEpisodeRowLive(cached, task);
          cached.liveSig = liveSig;
        }
        frag.appendChild(cached.tr);
        nextOrder[i] = ep.id;
      }
      return frag;
    };

    // 首批同步替换避免白屏闪烁；超过单批上限时按每 50 行让出主线程继续追加，防止多盘大列表阻塞 INP。
    const firstEnd = Math.min(UPLOAD_TABLE_BATCH_SIZE, filtered.length);
    renderedOrder = [];
    tbody.replaceChildren(buildChunkFragment(0, firstEnd));

    if (firstEnd >= filtered.length) {
      renderedOrder = nextOrder;
      pruneRowCache(episodes);
      return;
    }

    void (async () => {
      for (let start = firstEnd; start < filtered.length; start += UPLOAD_TABLE_BATCH_SIZE) {
        await yieldToMain();
        if (renderVersion !== tableRenderVersion || !tbody.isConnected) return;
        const end = Math.min(start + UPLOAD_TABLE_BATCH_SIZE, filtered.length);
        tbody.appendChild(buildChunkFragment(start, end));
      }
      if (renderVersion !== tableRenderVersion) return;
      renderedOrder = nextOrder;
      pruneRowCache(episodes);
    })();
  }

  return {
    init,
    openRoot,
    openRoots,
    closeEvents,
    syncNetdiskAutoUploadUI,
    closeQcDialog: () => qcController.close()
  };
}
