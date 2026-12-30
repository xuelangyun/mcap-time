/**
 * 紧凑美化网盘设置弹框控制器（无独立设置 Tab，所有网盘账号、线路、传输与守护进程配置收口在单弹框内）。
 */

const DEFAULT_HOSTS_TEXT = "10.200.100.61  disk.simiyun.cn\n10.200.100.200 oss.simiyun.cn";

function parseHostsText(raw) {
  const list = [];
  for (const line of String(raw || "").split(/\r?\n/)) {
    const trimmed = line.replace(/#.*$/, "").trim();
    if (!trimmed) continue;
    const parts = trimmed.split(/\s+/);
    if (parts.length < 2) continue;
    const ip = parts[0];
    for (let i = 1; i < parts.length; i++) {
      const host = parts[i].trim().toLowerCase();
      if (ip && host) list.push({ ip, host });
    }
  }
  return list;
}

function formatHostsText(mappings) {
  if (!Array.isArray(mappings) || !mappings.length) return DEFAULT_HOSTS_TEXT;
  return mappings.map((m) => `${m.ip}  ${m.host}`).join("\n");
}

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

export function createNetdiskSettingsController({
  dialog,
  onConfigChanged,
  onNotice
}) {
  let currentConfig = null;
  let savedAccounts = [];
  let activePane = "account"; // account | transfer | daemon
  let authMode = "pwd"; // pwd | aksk
  let selectedAccountId = "";
  let currentUploadRoute = "public";
  let autoDest = { space: "all", path: "", fileId: -1 };
  let autoPicker = { space: "all", currentId: 0, currentPath: "/", breadcrumbs: [{ id: 0, name: "个人空间", path: "/" }], entries: [] };
  let bound = false;

  function spaceLabel(sp) {
    if (sp === "org") return "部门空间";
    if (sp === "group") return "群组空间";
    if (sp === "shared") return "共享空间";
    return "个人空间";
  }

  function renderAutoDestPreview() {
    const elPrev = q("#ndAutoDestPreview");
    if (!elPrev) return;
    if (!autoDest.path && (!autoDest.fileId || autoDest.fileId <= 0)) {
      elPrev.textContent = "尚未选定（点击右侧选择个人或部门空间目录）";
      elPrev.classList.remove("is-set");
      elPrev.title = "";
      return;
    }
    const prefix = autoDest.space && autoDest.space !== "all" ? `[${spaceLabel(autoDest.space)}] ` : "[个人空间] ";
    const idSuffix = autoDest.fileId > 0 ? ` (#${autoDest.fileId})` : "";
    const text = `${prefix}${autoDest.path || `目录 #${autoDest.fileId}`}${idSuffix}`;
    elPrev.textContent = text;
    elPrev.title = text;
    elPrev.classList.add("is-set");
  }

  async function loadAutoDestDir(space = "all", parentId = 0, currentPath = "/", pushCrumb = false) {
    autoPicker.space = space;
    dialog.querySelectorAll("[data-nd-auto-space]").forEach((btn) => {
      btn.classList.toggle("is-active", btn.dataset.ndAutoSpace === space);
    });
    const listEl = q("#ndAutoDestList");
    if (listEl) {
      listEl.innerHTML = `<div class="nd-account-sub" style="padding:0.65rem;">正在加载云端目录…</div>`;
    }
    try {
      const qs = new URLSearchParams({
        space,
        parentId: String(parentId || 0),
        path: currentPath || "/"
      });
      const res = await apiJSON(`/api/netdisk/cloud/fs?${qs.toString()}`);
      if (!res.ok) {
        if (listEl) {
          listEl.innerHTML = `<div class="nd-account-sub" style="padding:0.65rem;color:var(--err-text);">${escapeHtml(res.error || "加载失败，请先在「网盘账号」中登录")}</div>`;
        }
        return;
      }
      const data = res.data || {};
      autoPicker.currentId = data.currentId || 0;
      autoPicker.currentPath = data.currentPath || "/";
      autoPicker.entries = data.entries || [];
      if (parentId === 0) {
        autoPicker.breadcrumbs = [{ id: 0, name: spaceLabel(space), path: "/" }];
      } else if (pushCrumb) {
        const idx = autoPicker.breadcrumbs.findIndex((c) => c.id === parentId);
        if (idx >= 0) {
          autoPicker.breadcrumbs = autoPicker.breadcrumbs.slice(0, idx + 1);
        } else {
          const base = String(currentPath || "/").replace(/\/+$/, "").split("/").filter(Boolean).pop() || `#${parentId}`;
          autoPicker.breadcrumbs.push({ id: parentId, name: base, path: currentPath });
        }
      }
      renderAutoDestPicker();
    } catch (err) {
      if (listEl) {
        listEl.innerHTML = `<div class="nd-account-sub" style="padding:0.65rem;color:var(--err-text);">${escapeHtml(err.message)}</div>`;
      }
    }
  }

  function renderAutoDestPicker() {
    const crumbsEl = q("#ndAutoDestCrumbs");
    if (crumbsEl) {
      crumbsEl.replaceChildren();
      autoPicker.breadcrumbs.forEach((c, idx) => {
        if (idx > 0) {
          const sep = document.createElement("span");
          sep.className = "nd-crumb-sep";
          sep.textContent = "/";
          crumbsEl.appendChild(sep);
        }
        const btn = document.createElement("button");
        btn.type = "button";
        btn.className = "nd-crumb-btn";
        btn.textContent = c.name;
        btn.dataset.ndAutoCrumbIdx = String(idx);
        crumbsEl.appendChild(btn);
      });
    }

    const listEl = q("#ndAutoDestList");
    if (!listEl) return;
    listEl.replaceChildren();
    if (!autoPicker.entries.length) {
      listEl.innerHTML = `<div class="nd-account-sub" style="padding:0.65rem;">当前目录下暂无子文件夹（可直接点击右上角「选定当前目录」）</div>`;
      return;
    }
    const frag = document.createDocumentFragment();
    for (const e of autoPicker.entries) {
      const row = document.createElement("div");
      row.className = "nd-fs-row";

      const name = document.createElement("span");
      name.className = "nd-fs-name mono";
      name.textContent = `☁️ ${e.name}${e.id > 0 ? ` (#${e.id})` : ""}`;
      name.title = e.path;

      const openBtn = document.createElement("button");
      openBtn.type = "button";
      openBtn.className = "nd-fs-open-btn";
      openBtn.textContent = "进入";
      openBtn.dataset.ndAutoOpenId = String(e.id);
      openBtn.dataset.ndAutoOpenPath = e.path;

      const pickBtn = document.createElement("button");
      pickBtn.type = "button";
      pickBtn.className = "btn btn-secondary btn-sm";
      pickBtn.style.padding = "0.1rem 0.45rem";
      pickBtn.style.fontSize = "0.72rem";
      pickBtn.textContent = "选定";
      pickBtn.dataset.ndAutoPickId = String(e.id);
      pickBtn.dataset.ndAutoPickPath = e.path;

      row.append(name, openBtn, pickBtn);
      frag.appendChild(row);
    }
    listEl.appendChild(frag);
  }

  const q = (sel) => dialog.querySelector(sel);

  function setFooterStatus(msg, tone = "") {
    const box = q("#ndDlgStatus");
    if (!box) return;
    box.textContent = msg || "";
    box.className = "nd-footer-status" + (tone ? ` is-${tone}` : "");
  }

  function setTestResult(msg, tone = "") {
    const box = q("#ndTestResult");
    if (!box) return;
    box.textContent = msg || "";
    box.className = "nd-test-result" + (tone ? ` is-${tone}` : "");
  }

  function switchPane(pane) {
    activePane = pane;
    dialog.querySelectorAll("[data-nd-pane-btn]").forEach((btn) => {
      const active = btn.dataset.ndPaneBtn === pane;
      btn.classList.toggle("is-active", active);
      btn.setAttribute("aria-selected", String(active));
    });
    dialog.querySelectorAll("[data-nd-pane]").forEach((el) => {
      el.hidden = el.dataset.ndPane !== pane;
    });
  }

  function setAuthMode(mode) {
    authMode = mode === "aksk" ? "aksk" : "pwd";
    dialog.querySelectorAll("[data-nd-auth-mode]").forEach((btn) => {
      btn.classList.toggle("is-active", btn.dataset.ndAuthMode === authMode);
    });
    const pwdWrap = q("#ndAuthPwdFields");
    const akWrap = q("#ndAuthAkFields");
    if (pwdWrap) pwdWrap.hidden = authMode !== "pwd";
    if (akWrap) akWrap.hidden = authMode !== "aksk";
  }

  function setRouteModeUI(mode) {
    currentUploadRoute = mode === "public" ? "public" : (mode === "hosts" ? "hosts" : "auto");
    dialog.querySelectorAll("[data-nd-dlg-route]").forEach((btn) => {
      btn.classList.toggle("is-active", btn.dataset.ndDlgRoute === currentUploadRoute);
    });
  }

  function updateHeaderBadge(snap) {
    const badge = q("#ndDlgConnBadge");
    if (!badge || !snap) return;
    badge.className = "netdisk-status-pill";
    if (snap.daemonReachable && snap.daemonInitialized) {
      badge.classList.add("is-ok");
      badge.innerHTML = `<span class="nd-dot"></span><span>已连接 · ${escapeHtml(snap.activeAccount || "已登录")}</span>`;
    } else if (snap.daemonReachable) {
      badge.classList.add("is-warn");
      badge.innerHTML = `<span class="nd-dot"></span><span>守护进程在线 · 待登录</span>`;
    } else {
      badge.classList.add("is-err");
      badge.innerHTML = `<span class="nd-dot"></span><span>守护进程未启动</span>`;
    }

    const meta = q("#ndDaemonProcMeta");
    if (meta && snap.process) {
      const p = snap.process;
      const runText = p.running ? `运行中 (PID ${p.pid})` : (snap.daemonReachable ? "外部进程在线" : "未运行");
      const binText = p.binaryPath ? p.binaryPath : "未检测到内置二进制";
      meta.textContent = `${runText} · 端口 ${p.port || "-"} · ${binText}`;
    }
  }

  function fillFormFromConfig(cfg) {
    if (!cfg) return;
    currentConfig = cfg;
    q("#ndEndpoint").value = cfg.endpoint || "https://disk.simiyun.cn/v8";
    q("#ndUsername").value = cfg.username || "";
    q("#ndTenantCode").value = cfg.tenantCode || "";
    q("#ndTenantId").value = String(cfg.tenantId || 0);
    q("#ndAccountType").value = cfg.accountType || "account";
    q("#ndCountryCode").value = cfg.countryCode || "+86";
    q("#ndClientUUID").value = cfg.clientUuid || "";
    q("#ndProxyHttp").value = cfg.proxyHttp || "";
    q("#ndProxyHttps").value = cfg.proxyHttps || "";
    q("#ndNoProxy").value = cfg.noProxy || "127.0.0.1,localhost";

    setRouteModeUI(cfg.uploadRouteMode || "auto");
    q("#ndHostsMappings").value = formatHostsText(cfg.hostsMappings);
    q("#ndHostsBrowseEnabled").checked = Boolean(cfg.hostsMappingEnabled);
    q("#ndUpSpeedLimitMB").value = String(Number(cfg.uploadSpeedLimitMb || 0));
    q("#ndUpConcLimit").value = String(cfg.uploadConcLimit || 4);
    q("#ndDefaultScheduler").value = cfg.defaultScheduler || "@scheduler 00:00-23:59 60m";

    if (q("#ndAutoAfterOss")) q("#ndAutoAfterOss").checked = Boolean(cfg.autoUploadAfterOss);
    if (q("#ndAutoAllowFailures")) q("#ndAutoAllowFailures").checked = cfg.autoUploadAllowFailures !== false;
    if (q("#ndAutoSwitchToNetdisk")) q("#ndAutoSwitchToNetdisk").checked = cfg.autoSwitchToNetdisk !== false;
    if (q("#ndAutoStartAndLogin")) q("#ndAutoStartAndLogin").checked = cfg.autoStartAndLoginOnOss !== false;
    if (q("#ndHashDedupEnabled")) q("#ndHashDedupEnabled").checked = cfg.hashDedupEnabled !== false;
    autoDest = {
      space: cfg.autoDestSpace || "all",
      path: cfg.autoDestPath || "",
      fileId: Number(cfg.autoDestFileId || -1)
    };
    renderAutoDestPreview();

    q("#ndDaemonHost").value = cfg.daemonHost || "127.0.0.1";
    q("#ndDaemonPort").value = String(cfg.daemonPort || 23998);
    q("#ndAuthToken").value = cfg.authToken || "";
    q("#ndAutoManage").checked = Boolean(cfg.autoManage);
    q("#ndAutoLogin").checked = Boolean(cfg.autoLogin);
    q("#ndUploadOnlyMode").checked = Boolean(cfg.uploadOnlyMode);
    q("#ndLowDiskWrite").checked = Boolean(cfg.lowDiskWrite);
    q("#ndSdkWorkers").value = String(cfg.sdkTotalWorkers || 4);
    q("#ndSdkCacheMB").value = String(Math.max(4, Math.round((cfg.sdkSqliteCacheKb || 32768) / 1024)));

    q("#ndSdkClientId").value = cfg.sdkClientId || "";
    q("#ndSdkClientSecret").value = "";
    const secHint = q("#ndSdkSecretStatus");
    if (secHint) {
      secHint.textContent = cfg.hasSdkClientSecret ? "已保存加密 ClientSecret（留空保持不变）" : "默认内置桌面端签名，一般无需填写";
    }
  }

  function renderSavedAccounts() {
    const listEl = q("#ndSavedAccountList");
    if (!listEl) return;
    listEl.replaceChildren();
    if (!savedAccounts.length) {
      const empty = document.createElement("div");
      empty.className = "nd-account-sub";
      empty.textContent = "暂无已保存网盘账号，在上方登录后自动加密保存。";
      listEl.appendChild(empty);
      return;
    }

    for (const acc of savedAccounts) {
      const row = document.createElement("div");
      row.className = "nd-account-row" + (acc.isActive ? " is-active" : "");

      const info = document.createElement("div");
      info.className = "nd-account-info";
      const name = document.createElement("div");
      name.className = "nd-account-name";
      name.textContent = `${acc.name}${acc.isActive ? "（当前）" : ""}`;
      const sub = document.createElement("div");
      sub.className = "nd-account-sub mono";
      sub.textContent = `${acc.endpoint} · ${acc.authMode === "aksk" ? `AK:${acc.accessKey}` : acc.username}${acc.tenantCode ? ` @${acc.tenantCode}` : ""}`;
      info.append(name, sub);

      const btns = document.createElement("div");
      btns.className = "nd-account-btns";

      const useBtn = document.createElement("button");
      useBtn.type = "button";
      useBtn.className = "btn btn-primary btn-sm";
      useBtn.textContent = "一键登录";
      useBtn.dataset.ndAccActivate = acc.id;

      const fillBtn = document.createElement("button");
      fillBtn.type = "button";
      fillBtn.className = "btn btn-secondary btn-sm";
      fillBtn.textContent = "填充";
      fillBtn.dataset.ndAccFill = acc.id;

      const delBtn = document.createElement("button");
      delBtn.type = "button";
      delBtn.className = "btn btn-ghost btn-sm";
      delBtn.textContent = "删除";
      delBtn.dataset.ndAccDel = acc.id;

      btns.append(useBtn, fillBtn, delBtn);
      row.append(info, btns);
      listEl.appendChild(row);
    }
  }

  function collectAuthPayload() {
    return {
      accountId: selectedAccountId,
      accountName: q("#ndAccountName").value.trim(),
      saveAccount: q("#ndSaveAccount").checked,
      authMode,
      endpoint: q("#ndEndpoint").value.trim(),
      username: q("#ndUsername").value.trim(),
      password: q("#ndPassword").value,
      tenantCode: q("#ndTenantCode").value.trim(),
      tenantId: Number(q("#ndTenantId").value || 0),
      accountType: q("#ndAccountType").value || "account",
      countryCode: q("#ndCountryCode").value.trim() || "+86",
      accessKey: q("#ndAccessKey").value.trim(),
      secretKey: q("#ndSecretKey").value,
      clientUuid: q("#ndClientUUID").value.trim(),
      proxyHttp: q("#ndProxyHttp").value.trim(),
      proxyHttps: q("#ndProxyHttps").value.trim(),
      noProxy: q("#ndNoProxy").value.trim() || "127.0.0.1,localhost"
    };
  }

  function collectDaemonPayload() {
    return {
      daemonHost: q("#ndDaemonHost").value.trim() || "127.0.0.1",
      daemonPort: Number(q("#ndDaemonPort").value || 23998),
      authToken: q("#ndAuthToken").value,
      autoManage: q("#ndAutoManage").checked,
      autoLogin: q("#ndAutoLogin").checked,
      uploadOnlyMode: q("#ndUploadOnlyMode").checked,
      lowDiskWrite: q("#ndLowDiskWrite").checked,
      sdkTotalWorkers: Number(q("#ndSdkWorkers").value || 4),
      sdkSqliteCacheKb: Math.max(4, Number(q("#ndSdkCacheMB").value || 32)) * 1024,
      uploadConcLimit: Number(q("#ndUpConcLimit").value || 4),
      hostsMappingEnabled: q("#ndHostsBrowseEnabled").checked,
      uploadRouteMode: currentUploadRoute,
      hostsMappings: parseHostsText(q("#ndHostsMappings").value),
      defaultScheduler: q("#ndDefaultScheduler").value.trim() || "@scheduler 00:00-23:59 60m",
      autoUploadAfterOss: Boolean(q("#ndAutoAfterOss")?.checked),
      autoUploadAllowFailures: Boolean(q("#ndAutoAllowFailures")?.checked),
      autoSwitchToNetdisk: Boolean(q("#ndAutoSwitchToNetdisk")?.checked),
      autoStartAndLoginOnOss: Boolean(q("#ndAutoStartAndLogin")?.checked),
      hashDedupEnabled: Boolean(q("#ndHashDedupEnabled")?.checked),
      autoDestSpace: autoDest.space || "all",
      autoDestPath: autoDest.path || "",
      autoDestFileId: Number(autoDest.fileId || -1)
    };
  }

  async function refreshData() {
    try {
      const [cfgRes, accRes] = await Promise.all([
        apiJSON("/api/netdisk/config"),
        apiJSON("/api/netdisk/accounts")
      ]);
      fillFormFromConfig(cfgRes.config);
      savedAccounts = Array.isArray(accRes.accounts) ? accRes.accounts : [];
      const activeAcc = savedAccounts.find((a) => a.isActive);
      selectedAccountId = activeAcc ? activeAcc.id : "";
      if (activeAcc) {
        q("#ndAccountName").value = activeAcc.name || "";
        if (activeAcc.authMode === "aksk") {
          q("#ndAccessKey").value = activeAcc.accessKey || "";
          setAuthMode("aksk");
        } else {
          setAuthMode("pwd");
        }
        q("#ndPassword").placeholder = activeAcc.hasPassword ? "已加密保存（留空则沿用原密码）" : "输入登录密码";
        q("#ndSecretKey").placeholder = activeAcc.hasSecretKey ? "已加密保存（留空则沿用原密钥）" : "输入 SecretKey";
      }
      renderSavedAccounts();
    } catch (err) {
      setFooterStatus(err.message || "加载网盘设置失败", "err");
    }
  }

  function bindEvents() {
    if (bound) return;
    bound = true;

    dialog.querySelectorAll("[data-nd-pane-btn]").forEach((btn) => {
      btn.addEventListener("click", () => switchPane(btn.dataset.ndPaneBtn));
    });

    dialog.querySelectorAll("[data-nd-auth-mode]").forEach((btn) => {
      btn.addEventListener("click", () => setAuthMode(btn.dataset.ndAuthMode));
    });

    dialog.querySelectorAll("[data-nd-dlg-route]").forEach((btn) => {
      btn.addEventListener("click", () => setRouteModeUI(btn.dataset.ndDlgRoute));
    });

    dialog.querySelectorAll("[data-nd-toggle-secret]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const input = q(`#${btn.dataset.ndToggleSecret}`);
        if (!input) return;
        const isPwd = input.type === "password";
        input.type = isPwd ? "text" : "password";
        btn.textContent = isPwd ? "隐藏" : "显示";
      });
    });

    // 测试连接（内联反馈，不再二次弹窗）
    q("#ndTestConnBtn")?.addEventListener("click", async () => {
      const btn = q("#ndTestConnBtn");
      btn.disabled = true;
      setTestResult("正在测试连通性与鉴权…");
      try {
        const res = await apiJSON("/api/netdisk/auth/test", {
          method: "POST",
          body: JSON.stringify(collectAuthPayload())
        });
        if (res.ok) {
          setTestResult(`✓ ${res.message}`, "ok");
        } else {
          setTestResult(`✕ ${res.error || "连接失败"}`, "err");
        }
      } catch (err) {
        setTestResult(`✕ ${err.message}`, "err");
      } finally {
        btn.disabled = false;
      }
    });

    // 登录并初始化守护进程
    q("#ndAuthForm")?.addEventListener("submit", async (evt) => {
      evt.preventDefault();
      const btn = q("#ndLoginSubmitBtn");
      btn.disabled = true;
      setFooterStatus("正在登录网盘并初始化守护进程…");
      try {
        const res = await apiJSON("/api/netdisk/auth/init", {
          method: "POST",
          body: JSON.stringify(collectAuthPayload())
        });
        if (Array.isArray(res.accounts)) {
          savedAccounts = res.accounts;
          renderSavedAccounts();
        }
        if (!res.ok) {
          throw new Error(res.error || "登录初始化失败");
        }
        q("#ndPassword").value = "";
        q("#ndSecretKey").value = "";
        setFooterStatus("网盘登录并初始化成功", "ok");
        onNotice?.("网盘账号已登录并初始化完成");
        onConfigChanged?.();
      } catch (err) {
        setFooterStatus(err.message || "网盘登录失败", "err");
      } finally {
        btn.disabled = false;
      }
    });

    // 注销当前会话
    q("#ndLogoutBtn")?.addEventListener("click", async () => {
      setFooterStatus("正在注销网盘会话…");
      try {
        const res = await apiJSON("/api/netdisk/auth/logout", { method: "POST" });
        if (!res.ok) throw new Error(res.error || "注销失败");
        setFooterStatus("已注销网盘会话", "ok");
        onConfigChanged?.();
      } catch (err) {
        setFooterStatus(err.message || "注销失败", "err");
      }
    });

    // 已保存账号列表操作（事件委托）
    q("#ndSavedAccountList")?.addEventListener("click", async (evt) => {
      const actBtn = evt.target.closest("[data-nd-acc-activate]");
      if (actBtn) {
        actBtn.disabled = true;
        setFooterStatus("正在切换并登录网盘账号…");
        try {
          const res = await apiJSON("/api/netdisk/accounts/activate", {
            method: "POST",
            body: JSON.stringify({ id: actBtn.dataset.ndAccActivate })
          });
          if (Array.isArray(res.accounts)) {
            savedAccounts = res.accounts;
            renderSavedAccounts();
          }
          if (!res.ok) throw new Error(res.error || "切换登录失败");
          setFooterStatus("账号切换并登录成功", "ok");
          onConfigChanged?.();
        } catch (err) {
          setFooterStatus(err.message || "切换登录失败", "err");
        } finally {
          actBtn.disabled = false;
        }
        return;
      }

      const fillBtn = evt.target.closest("[data-nd-acc-fill]");
      if (fillBtn) {
        const acc = savedAccounts.find((a) => a.id === fillBtn.dataset.ndAccFill);
        if (!acc) return;
        selectedAccountId = acc.id;
        q("#ndEndpoint").value = acc.endpoint || "";
        q("#ndAccountName").value = acc.name || "";
        q("#ndUsername").value = acc.username || "";
        q("#ndPassword").value = "";
        q("#ndPassword").placeholder = acc.hasPassword ? "已加密保存（留空沿用原密码）" : "输入密码";
        q("#ndTenantCode").value = acc.tenantCode || "";
        q("#ndTenantId").value = String(acc.tenantId || 0);
        q("#ndAccountType").value = acc.accountType || "account";
        q("#ndCountryCode").value = acc.countryCode || "+86";
        q("#ndAccessKey").value = acc.accessKey || "";
        q("#ndSecretKey").value = "";
        q("#ndClientUUID").value = acc.clientUuid || "";
        q("#ndProxyHttp").value = acc.proxyHttp || "";
        q("#ndProxyHttps").value = acc.proxyHttps || "";
        q("#ndNoProxy").value = acc.noProxy || "127.0.0.1,localhost";
        setAuthMode(acc.authMode || "pwd");
        setFooterStatus(`已填充账号「${acc.name}」到表单`);
        return;
      }

      const delBtn = evt.target.closest("[data-nd-acc-del]");
      if (delBtn) {
        if (!window.confirm("确认删除该已保存的网盘账号？")) return;
        try {
          const res = await apiJSON(`/api/netdisk/accounts?id=${encodeURIComponent(delBtn.dataset.ndAccDel)}`, { method: "DELETE" });
          savedAccounts = Array.isArray(res.accounts) ? res.accounts : [];
          renderSavedAccounts();
          setFooterStatus("已删除保存的网盘账号", "ok");
        } catch (err) {
          setFooterStatus(err.message || "删除失败", "err");
        }
      }
    });

    // 恢复默认内网 Hosts 映射
    q("#ndResetHostsBtn")?.addEventListener("click", () => {
      q("#ndHostsMappings").value = DEFAULT_HOSTS_TEXT;
      setFooterStatus("已恢复默认内网 Hosts 映射（点击保存/应用生效）");
    });

    // 内嵌默认云端目标目录选择器交互
    q("#ndAutoDestPickBtn")?.addEventListener("click", () => {
      const box = q("#ndAutoDestPickerBox");
      if (!box) return;
      const willOpen = box.hidden;
      box.hidden = !willOpen;
      if (willOpen) {
        void loadAutoDestDir(autoDest.space || "all", 0, "/");
      }
    });

    q("#ndAutoDestClearBtn")?.addEventListener("click", () => {
      autoDest = { space: "all", path: "", fileId: -1 };
      renderAutoDestPreview();
      setFooterStatus("已清空默认云端目标目录（点击「保存并立即应用」落盘）");
    });

    q("#ndAutoDestSpaces")?.addEventListener("click", (evt) => {
      const btn = evt.target.closest("[data-nd-auto-space]");
      if (btn) void loadAutoDestDir(btn.dataset.ndAutoSpace, 0, "/");
    });

    q("#ndAutoDestRefreshBtn")?.addEventListener("click", () => {
      void loadAutoDestDir(autoPicker.space, autoPicker.currentId, autoPicker.currentPath);
    });

    q("#ndAutoDestMkdirBtn")?.addEventListener("click", async () => {
      const name = window.prompt(`在 ${autoPicker.currentPath} 下新建云端文件夹：`);
      if (!name || !name.trim()) return;
      try {
        await apiJSON("/api/netdisk/cloud/mkdir", {
          method: "POST",
          body: JSON.stringify({
            parentId: autoPicker.currentId,
            currentPath: autoPicker.currentPath,
            name: name.trim()
          })
        });
        void loadAutoDestDir(autoPicker.space, autoPicker.currentId, autoPicker.currentPath);
      } catch (err) {
        setFooterStatus(err.message || "新建云端目录失败", "err");
      }
    });

    q("#ndAutoDestUseCurrentBtn")?.addEventListener("click", () => {
      if (autoPicker.space !== "all" && autoPicker.currentId <= 0) {
        setFooterStatus("部门/群组/共享空间请先进入具体的下级目录后再选定", "err");
        return;
      }
      autoDest = {
        space: autoPicker.space,
        path: autoPicker.currentPath || "/",
        fileId: autoPicker.currentId > 0 ? autoPicker.currentId : -1
      };
      renderAutoDestPreview();
      const box = q("#ndAutoDestPickerBox");
      if (box) box.hidden = true;
      setFooterStatus("已选定默认云端目标目录（点击「保存并立即应用」保存生效）", "ok");
    });

    q("#ndAutoDestCrumbs")?.addEventListener("click", (evt) => {
      const btn = evt.target.closest("[data-nd-auto-crumb-idx]");
      if (!btn) return;
      const idx = Number(btn.dataset.ndAutoCrumbIdx);
      const target = autoPicker.breadcrumbs[idx];
      if (!target) return;
      autoPicker.breadcrumbs = autoPicker.breadcrumbs.slice(0, idx + 1);
      void loadAutoDestDir(autoPicker.space, target.id, target.path);
    });

    q("#ndAutoDestList")?.addEventListener("click", (evt) => {
      const openBtn = evt.target.closest("[data-nd-auto-open-id]");
      if (openBtn) {
        void loadAutoDestDir(autoPicker.space, Number(openBtn.dataset.ndAutoOpenId), openBtn.dataset.ndAutoOpenPath, true);
        return;
      }
      const pickBtn = evt.target.closest("[data-nd-auto-pick-id]");
      if (pickBtn) {
        autoDest = {
          space: autoPicker.space,
          path: pickBtn.dataset.ndAutoPickPath || "/",
          fileId: Number(pickBtn.dataset.ndAutoPickId || -1)
        };
        renderAutoDestPreview();
        const box = q("#ndAutoDestPickerBox");
        if (box) box.hidden = true;
        setFooterStatus("已选定默认云端目标目录（点击「保存并立即应用」保存生效）", "ok");
      }
    });

    // 保存并应用线路 + 限速 + 并发设置
    q("#ndSaveTransferBtn")?.addEventListener("click", async () => {
      const btn = q("#ndSaveTransferBtn");
      btn.disabled = true;
      setFooterStatus("正在保存并热应用线路与传输参数…");
      try {
        const daemonRes = await apiJSON("/api/netdisk/config/daemon", {
          method: "POST",
          body: JSON.stringify(collectDaemonPayload())
        });
        const speedMB = Math.max(0, Number(q("#ndUpSpeedLimitMB").value || 0));
        const upConc = Math.max(1, Math.min(16, Number(q("#ndUpConcLimit").value || 4)));
        await apiJSON("/api/netdisk/settings/speed-limit", {
          method: "POST",
          body: JSON.stringify({ UploadLimit: Math.round(speedMB * 1024 * 1024), DownloadLimit: 0 })
        }).catch(() => null);
        await apiJSON("/api/netdisk/settings/concurrent-limit", {
          method: "POST",
          body: JSON.stringify({ UploadConcurrentLimit: upConc, DownloadConcurrentLimit: 1 })
        }).catch(() => null);
        setFooterStatus(daemonRes.uploadRouteMessage || "线路与传输参数已保存", "ok");
        onConfigChanged?.();
      } catch (err) {
        setFooterStatus(err.message || "保存传输参数失败", "err");
      } finally {
        btn.disabled = false;
      }
    });

    // 保存守护进程与低 I/O 设置
    q("#ndSaveDaemonBtn")?.addEventListener("click", async () => {
      const btn = q("#ndSaveDaemonBtn");
      btn.disabled = true;
      setFooterStatus("正在保存守护进程设置…");
      try {
        const res = await apiJSON("/api/netdisk/config/daemon", {
          method: "POST",
          body: JSON.stringify(collectDaemonPayload())
        });
        setFooterStatus(res.uploadRouteMessage || "守护进程配置已保存（部分底层参数重启后生效）", "ok");
        onConfigChanged?.();
      } catch (err) {
        setFooterStatus(err.message || "保存失败", "err");
      } finally {
        btn.disabled = false;
      }
    });

    // 守护进程启停/重启/清日志/安全退出
    q("#ndDaemonStartBtn")?.addEventListener("click", async () => {
      setFooterStatus("正在启动 file-sync 守护进程…");
      try {
        await apiJSON("/api/netdisk/daemon/start", { method: "POST" });
        setFooterStatus("守护进程启动指令已执行", "ok");
        onConfigChanged?.();
      } catch (err) {
        setFooterStatus(err.message || "启动失败", "err");
      }
    });

    q("#ndDaemonRestartBtn")?.addEventListener("click", async () => {
      setFooterStatus("正在重启 file-sync 守护进程…");
      try {
        await apiJSON("/api/netdisk/daemon/restart", { method: "POST" });
        setFooterStatus("守护进程已重启", "ok");
        onConfigChanged?.();
      } catch (err) {
        setFooterStatus(err.message || "重启失败", "err");
      }
    });

    q("#ndDaemonCleanLogsBtn")?.addEventListener("click", async () => {
      try {
        const res = await apiJSON("/api/netdisk/daemon/clean-logs", { method: "POST" });
        setFooterStatus(`已清理 ${res.removed || 0} 个旧日志文件`, "ok");
      } catch (err) {
        setFooterStatus(err.message || "清理日志失败", "err");
      }
    });

    q("#ndDaemonSafeExitBtn")?.addEventListener("click", async () => {
      if (!window.confirm("确认安全退出网盘 SDK？（会先暂停活跃任务并保存续传点，不会关闭 MCAP Time 主程序）")) return;
      setFooterStatus("正在安全退出网盘 SDK…");
      try {
        const res = await apiJSON("/api/netdisk/daemon/safe-exit", {
          method: "POST",
          body: JSON.stringify({ logoutSdk: true })
        });
        if (!res.ok) throw new Error(res.error || "安全退出被阻塞");
        setFooterStatus(res.summary?.message || "网盘 SDK 已安全退出", "ok");
        onConfigChanged?.();
      } catch (err) {
        setFooterStatus(err.message || "安全退出失败", "err");
      }
    });

    // 保存自定义 SDK Client 凭据
    q("#ndSaveSdkClientBtn")?.addEventListener("click", async () => {
      setFooterStatus("正在保存自定义 SDK 凭据…");
      try {
        const res = await apiJSON("/api/netdisk/config/sdk-client", {
          method: "POST",
          body: JSON.stringify({
            clientId: q("#ndSdkClientId").value.trim(),
            clientSecret: q("#ndSdkClientSecret").value.trim()
          })
        });
        fillFormFromConfig(res.config);
        setFooterStatus("SDK 凭据已加密保存", "ok");
      } catch (err) {
        setFooterStatus(err.message || "保存 SDK 凭据失败", "err");
      }
    });

    // 刷新守护进程内存/磁盘日志
    q("#ndRefreshDaemonLogsBtn")?.addEventListener("click", async () => {
      try {
        const res = await apiJSON("/api/netdisk/daemon/logs");
        const pre = q("#ndDaemonLogsPre");
        if (pre) {
          pre.textContent = Array.isArray(res.lines) && res.lines.length
            ? res.lines.join("\n")
            : "暂无守护进程日志输出";
        }
      } catch (err) {
        setFooterStatus(err.message || "读取日志失败", "err");
      }
    });
  }

  return {
    async open(initialPane = "account", latestSnapshot = null) {
      bindEvents();
      switchPane(initialPane);
      setTestResult("");
      setFooterStatus("");
      if (latestSnapshot) updateHeaderBadge(latestSnapshot);
      dialog.showModal();
      await refreshData();
    },
    updateSnapshot(snap) {
      if (dialog?.open) {
        updateHeaderBadge(snap);
      }
    },
    getConfig() {
      return currentConfig;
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
