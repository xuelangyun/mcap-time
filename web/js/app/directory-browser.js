/**
 * 本地目录浏览控制器。
 * 使用请求取消避免快速切换目录时旧响应覆盖新状态，并通过事件委托管理目录项。
 */
export function createDirectoryBrowser({ state, el }) {
  let activeRequest = null;

  async function loadDirectory(targetPath, fallbackToRootOnError = false) {
    activeRequest?.abort();
    const controller = new AbortController();
    activeRequest = controller;
    el.dirError.hidden = true;

    try {
      const url = `/api/fs/list?path=${encodeURIComponent(targetPath || "")}`;
      const resp = await fetch(url, { signal: controller.signal });
      const data = await resp.json();

      // 只允许最新请求更新页面状态。
      if (activeRequest !== controller) return;
      if (!resp.ok) {
        if (fallbackToRootOnError && targetPath) {
          await loadDirectory("", false);
          return;
        }
        throw new Error(data.error || "读取目录失败");
      }

      state.dirBrowseCurrent = data.currentPath || "";
      state.dirBrowseParent = data.parentPath || "";
      state.dirBrowseIsRoot = Boolean(data.isRootList);

      el.dirCurrentPath.textContent = data.isRootList ? "盘符 / 根入口" : data.currentPath;
      el.dirUpBtn.disabled = Boolean(data.isRootList);
      el.dirConfirmBtn.disabled = Boolean(data.isRootList || !data.currentPath);

      renderDirectoryList(data.entries || []);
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
      void loadDirectory(button.dataset.directoryPath || "", false);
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

  function cancel() {
    activeRequest?.abort();
    activeRequest = null;
  }

  return { bindEvents, loadDirectory, cancel };
}
