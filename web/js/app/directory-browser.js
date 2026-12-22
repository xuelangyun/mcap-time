/**
 * 本地目录浏览控制器。
 * 使用请求取消避免快速切换目录时旧响应覆盖新状态，并通过事件委托管理目录项；
 * 在盘符/根入口列表内直接合并置顶外挂磁盘 rosbagdata/data_original 目录并自动勾选。
 */
export function createDirectoryBrowser({ state, el }) {
  let activeRequest = null;
  let currentEntries = [];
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

  function updateFooterAndConfirm() {
    const count = selectedDetectedPaths.size;
    if (count > 0) {
      el.dirConfirmBtn.disabled = false;
      el.dirConfirmBtn.textContent = count > 1 ? `${baseConfirmLabel} (${count}个)` : baseConfirmLabel;
      if (el.dirFooterHint) {
        el.dirFooterHint.textContent = `已自动选中 ${count} 个外挂数据目录，按 Enter 或点击右侧确认`;
      }
      return;
    }

    el.dirConfirmBtn.disabled = Boolean(state.dirBrowseIsRoot || !state.dirBrowseCurrent);
    el.dirConfirmBtn.textContent = baseConfirmLabel;

    if (el.dirFooterHint) {
      if (state.dirBrowseIsRoot) {
        if (detectedDirs.length > 0) {
          const allAdded = detectedDirs.every((d) => existingPathKeys.has(normalizePathKey(d.path)));
          el.dirFooterHint.textContent = allAdded
            ? "外挂数据目录已全部添加，可勾选重新选择或点击盘符浏览"
            : "勾选外挂数据目录可直接确认，或点击盘符进入子目录";
        } else {
          el.dirFooterHint.textContent = "点击盘符进入子目录";
        }
      } else {
        el.dirFooterHint.textContent = "点击目录名进入子目录，或点右侧选择当前目录";
      }
    }
  }

  function findMatchingRootEntry(detectedPath, entries) {
    const dKey = normalizePathKey(detectedPath);
    if (!dKey) return null;
    for (const entry of entries) {
      const rKey = normalizePathKey(entry.path);
      if (!rKey) continue;
      if (dKey === rKey || dKey.startsWith(rKey.endsWith("\\") ? rKey : `${rKey}\\`)) {
        return entry;
      }
    }
    return null;
  }

  function renderDirectoryList(entries) {
    currentEntries = Array.isArray(entries) ? entries : [];
    const fragment = document.createDocumentFragment();

    if (state.dirBrowseIsRoot && detectedDirs.length > 0) {
      const matchedRootKeys = new Set();
      // 未添加的置顶，已添加的紧随其后
      const orderedDetected = [...detectedDirs].sort((a, b) => {
        const aAdded = existingPathKeys.has(normalizePathKey(a.path)) ? 1 : 0;
        const bAdded = existingPathKeys.has(normalizePathKey(b.path)) ? 1 : 0;
        return aAdded - bAdded;
      });

      for (const d of orderedDetected) {
        const rootEntry = findMatchingRootEntry(d.path, currentEntries);
        if (rootEntry) {
          matchedRootKeys.add(normalizePathKey(rootEntry.path));
        }
        const checked = selectedDetectedPaths.has(d.path);
        const alreadyAdded = existingPathKeys.has(normalizePathKey(d.path));

        const li = document.createElement("li");
        li.className = `dir-root-detected${checked ? " is-selected" : ""}`;

        const label = document.createElement("label");
        label.className = "dir-root-check";

        const checkbox = document.createElement("input");
        checkbox.type = "checkbox";
        checkbox.checked = checked;
        checkbox.dataset.detectedPath = d.path;

        const info = document.createElement("span");
        info.className = "dir-root-info";

        const pathSpan = document.createElement("span");
        pathSpan.className = "mono dir-root-path";
        pathSpan.textContent = d.path;
        pathSpan.title = d.path;

        const tags = document.createElement("span");
        tags.className = "dir-root-tags";

        const autoTag = document.createElement("span");
        autoTag.className = "dir-tag-auto";
        autoTag.textContent = "外挂数据盘";
        tags.appendChild(autoTag);

        if (alreadyAdded) {
          const addedTag = document.createElement("span");
          addedTag.className = "dir-tag-added";
          addedTag.textContent = "已添加";
          tags.appendChild(addedTag);
        }

        info.append(pathSpan, tags);
        label.append(checkbox, info);
        li.appendChild(label);

        if (rootEntry) {
          const browseBtn = document.createElement("button");
          browseBtn.type = "button";
          browseBtn.className = "dir-browse-btn";
          browseBtn.dataset.directoryPath = rootEntry.path;
          browseBtn.title = `浏览 ${rootEntry.name} 盘内其他目录`;
          browseBtn.textContent = "浏览盘符 →";
          li.appendChild(browseBtn);
        }

        fragment.appendChild(li);
      }

      for (const entry of currentEntries) {
        if (matchedRootKeys.has(normalizePathKey(entry.path))) {
          continue;
        }
        fragment.appendChild(createNormalDirItem(entry));
      }

      if (!fragment.childNodes.length) {
        el.dirList.replaceChildren(createEmptyItem());
        return;
      }
      el.dirList.replaceChildren(fragment);
      return;
    }

    if (!currentEntries.length) {
      el.dirList.replaceChildren(createEmptyItem());
      return;
    }

    for (const entry of currentEntries) {
      fragment.appendChild(createNormalDirItem(entry));
    }
    el.dirList.replaceChildren(fragment);
  }

  function createEmptyItem() {
    const empty = document.createElement("li");
    empty.className = "dir-empty-msg";
    empty.textContent = "该目录下无子目录";
    return empty;
  }

  function createNormalDirItem(entry) {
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
    return li;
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
    } else if (options?.clearSelectedDetected && selectedDetectedPaths.size > 0) {
      selectedDetectedPaths.clear();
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
        } else if (!multiSelect && detectedDirs.length > 0) {
          selectedDetectedPaths.add(detectedDirs[0].path);
        }
      } else if (Array.isArray(data.detectedDataDirs)) {
        detectedDirs = data.detectedDataDirs;
        const validPaths = new Set(detectedDirs.map((d) => d.path));
        for (const p of Array.from(selectedDetectedPaths)) {
          if (!validPaths.has(p)) selectedDetectedPaths.delete(p);
        }
      }

      renderDirectoryList(data.entries || []);
      updateFooterAndConfirm();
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

    el.dirList.addEventListener("change", (evt) => {
      const input = evt.target.closest?.("input[data-detected-path]");
      if (!input || !el.dirList.contains(input)) return;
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
      renderDirectoryList(currentEntries);
      updateFooterAndConfirm();
    });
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
    return loadDirectory("", true, opts);
  }

  function cancel() {
    activeRequest?.abort();
    activeRequest = null;
  }

  return { bindEvents, loadDirectory, redetect, getSelectedPaths, cancel };
}
