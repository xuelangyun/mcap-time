/**
 * 本地目录浏览控制器。
 * 使用请求取消避免快速切换目录时旧响应覆盖新状态，并通过事件委托管理目录项；
 * 打开选择窗口时自动识别外挂磁盘 rosbagdata/data_original 目录并默认勾选。
 */
export function createDirectoryBrowser({ state, el }) {
  let activeRequest = null;
  let detectedDirs = [];
  let selectedDetectedPaths = new Set();
  let existingPathKeys = new Set();
  let multiSelect = true;
  let baseConfirmLabel = "选择当前目录并添加";
  let lastDetectOptions = null;

  function normalizePathKey(raw) {
    const trimmed = String(raw || "").trim().replace(/\//g, "\\");
    if (!trimmed) return "";
    if (/^[a-zA-Z]:\\?$/.test(trimmed)) {
      return `${trimmed[0].toLowerCase()}:\\`;
    }
    return trimmed.replace(/\\+$/, "").toLowerCase();
  }

  function updateConfirmButton() {
    const count = selectedDetectedPaths.size;
    if (count > 0) {
      el.dirConfirmBtn.disabled = false;
      el.dirConfirmBtn.textContent = count > 1 ? `${baseConfirmLabel} (${count}个)` : baseConfirmLabel;
      return;
    }
    el.dirConfirmBtn.disabled = Boolean(state.dirBrowseIsRoot || !state.dirBrowseCurrent);
    el.dirConfirmBtn.textContent = baseConfirmLabel;
  }

  function renderDetectedList() {
    if (!el.dirDetectedWrap || !el.dirDetectedList) return;
    if (!detectedDirs.length) {
      el.dirDetectedWrap.hidden = true;
      el.dirDetectedList.replaceChildren();
      return;
    }

    el.dirDetectedWrap.hidden = false;
    const selectedCount = selectedDetectedPaths.size;
    if (el.dirDetectedHint) {
      const allAdded = detectedDirs.every((d) => existingPathKeys.has(normalizePathKey(d.path)));
      if (selectedCount > 0) {
        el.dirDetectedHint.textContent = `已自动选中 ${selectedCount} 个目录，按 Enter 或点击右下角确认即可`;
      } else if (allAdded) {
        el.dirDetectedHint.textContent = "已全部添加，可勾选重新选择或在下方浏览其他目录";
      } else {
        el.dirDetectedHint.textContent = "勾选后可直接确认，或在下方浏览其他目录";
      }
    }

    const fragment = document.createDocumentFragment();
    for (const entry of detectedDirs) {
      const li = document.createElement("li");
      const label = document.createElement("label");
      const checked = selectedDetectedPaths.has(entry.path);
      const alreadyAdded = existingPathKeys.has(normalizePathKey(entry.path));
      label.className = `dir-detected-item${checked ? " is-selected" : ""}`;

      const checkbox = document.createElement("input");
      checkbox.type = "checkbox";
      checkbox.checked = checked;
      checkbox.dataset.detectedPath = entry.path;

      const pathSpan = document.createElement("span");
      pathSpan.className = "mono dir-detected-path";
      pathSpan.textContent = entry.path;
      pathSpan.title = entry.path;

      label.append(checkbox, pathSpan);

      if (alreadyAdded) {
        const badge = document.createElement("span");
        badge.className = "dir-detected-badge";
        badge.textContent = "已添加";
        label.appendChild(badge);
      }

      li.appendChild(label);
      fragment.appendChild(li);
    }
    el.dirDetectedList.replaceChildren(fragment);
  }

  async function loadDirectory(targetPath, fallbackToRootOnError = false, options = null) {
    activeRequest?.abort();
    const controller = new AbortController();
    activeRequest = controller;
    el.dirError.hidden = true;

    const autoDetect = Boolean(options?.autoSelectDetected);
    if (autoDetect) {
      lastDetectOptions = {
        autoSelectDetected: true,
        existingPaths: Array.isArray(options.existingPaths) ? [...options.existingPaths] : [],
        multiSelect: options.multiSelect !== false,
        confirmLabel: options.confirmLabel || el.dirConfirmBtn.textContent || "选择当前目录并添加"
      };
      detectedDirs = [];
      selectedDetectedPaths = new Set();
      existingPathKeys = new Set(lastDetectOptions.existingPaths.map(normalizePathKey).filter(Boolean));
      multiSelect = lastDetectOptions.multiSelect;
      baseConfirmLabel = lastDetectOptions.confirmLabel;
      renderDetectedList();
    } else if (options?.clearSelectedDetected && selectedDetectedPaths.size > 0) {
      selectedDetectedPaths.clear();
      renderDetectedList();
    }

    try {
      const query = new URLSearchParams({ path: targetPath || "" });
      if (autoDetect) {
        query.set("detect", "1");
      }
      const resp = await fetch(`/api/fs/list?${query.toString()}`, { signal: controller.signal });
      const data = await resp.json();

      // 只允许最新请求更新页面状态。
      if (activeRequest !== controller) return;
      if (!resp.ok) {
        if (fallbackToRootOnError && targetPath) {
          await loadDirectory("", false, options);
          return;
        }
        throw new Error(data.error || "读取目录失败");
      }

      state.dirBrowseCurrent = data.currentPath || "";
      state.dirBrowseParent = data.parentPath || "";
      state.dirBrowseIsRoot = Boolean(data.isRootList);

      el.dirCurrentPath.textContent = data.isRootList ? "盘符 / 根入口" : data.currentPath;
      el.dirUpBtn.disabled = Boolean(data.isRootList);

      if (autoDetect && Array.isArray(data.detectedDataDirs)) {
        detectedDirs = data.detectedDataDirs;
        const unadded = detectedDirs.filter((d) => !existingPathKeys.has(normalizePathKey(d.path)));
        if (unadded.length > 0) {
          if (multiSelect) {
            for (const d of unadded) {
              selectedDetectedPaths.add(d.path);
            }
          } else {
            selectedDetectedPaths.add(unadded[0].path);
          }
          // 单个自动识别目录时同步定位到该目录，便于直观查看
          if (unadded.length === 1 && normalizePathKey(data.currentPath) !== normalizePathKey(unadded[0].path)) {
            renderDetectedList();
            updateConfirmButton();
            await loadDirectory(unadded[0].path, false, null);
            if (selectedDetectedPaths.size > 0) {
              el.dirConfirmBtn.focus();
            }
            return;
          }
        } else if (!multiSelect && detectedDirs.length > 0) {
          selectedDetectedPaths.add(detectedDirs[0].path);
        }
        renderDetectedList();
      } else if (Array.isArray(data.detectedDataDirs)) {
        detectedDirs = data.detectedDataDirs;
        const validPaths = new Set(detectedDirs.map((d) => d.path));
        for (const p of Array.from(selectedDetectedPaths)) {
          if (!validPaths.has(p)) selectedDetectedPaths.delete(p);
        }
        renderDetectedList();
      }

      updateConfirmButton();
      renderDirectoryList(data.entries || []);
      if (autoDetect && selectedDetectedPaths.size > 0) {
        el.dirConfirmBtn.focus();
      }
    } catch (err) {
      if (err.name === "AbortError" || activeRequest !== controller) return;
      el.dirError.textContent = err.message || "目录读取失败";
      el.dirError.hidden = false;
    } finally {
      if (activeRequest === controller) {
        activeRequest = null;
      }
    }
  }

  // 目录项使用容器级事件委托，避免每次刷新都为每个子目录创建监听器。
  function bindEvents() {
    el.dirList.addEventListener("click", (evt) => {
      const button = evt.target.closest?.("button[data-directory-path]");
      if (!button || !el.dirList.contains(button)) return;
      void loadDirectory(button.dataset.directoryPath || "", false, { clearSelectedDetected: true });
    });

    el.dirDetectedList?.addEventListener("change", (evt) => {
      const input = evt.target.closest?.("input[data-detected-path]");
      if (!input || !el.dirDetectedList.contains(input)) return;
      const p = input.dataset.detectedPath || "";
      if (!p) return;
      if (input.checked) {
        if (!multiSelect) {
          selectedDetectedPaths.clear();
        }
        selectedDetectedPaths.add(p);
      } else {
        selectedDetectedPaths.delete(p);
      }
      renderDetectedList();
      updateConfirmButton();
    });
  }

  function renderDirectoryList(entries) {
    if (!entries.length) {
      const empty = document.createElement("li");
      empty.className = "dir-empty-msg";
      empty.textContent = "该目录下无子目录";
      el.dirList.replaceChildren(empty);
      return;
    }

    const fragment = document.createDocumentFragment();
    for (const entry of entries) {
      const li = document.createElement("li");
      const button = document.createElement("button");
      button.type = "button";
      button.className = "dir-item-btn";
      button.dataset.directoryPath = entry.path;

      const name = document.createElement("span");
      name.className = "mono";
      name.textContent = entry.name;

      const arrow = document.createElement("span");
      arrow.textContent = "进入 →";
      arrow.className = "dialog-hint";

      button.append(name, arrow);
      li.appendChild(button);
      fragment.appendChild(li);
    }
    el.dirList.replaceChildren(fragment);
  }

  function getSelectedPaths() {
    if (selectedDetectedPaths.size > 0) {
      return Array.from(selectedDetectedPaths);
    }
    if (!state.dirBrowseIsRoot && state.dirBrowseCurrent) {
      return [state.dirBrowseCurrent];
    }
    return [];
  }

  function redetect() {
    const opts = lastDetectOptions || {
      autoSelectDetected: true,
      existingPaths: [],
      multiSelect,
      confirmLabel: baseConfirmLabel
    };
    return loadDirectory(state.dirBrowseCurrent || "", true, opts);
  }

  function cancel() {
    activeRequest?.abort();
    activeRequest = null;
  }

  return { bindEvents, loadDirectory, redetect, getSelectedPaths, cancel };
}
