/**
 * 独立实时上传日志面板：
 * - 与上传状态/数据表完全解耦，仅消费独立 SSE `event: log` 与初始快照日志；
 * - 采用增量节点追加 + 头部淘汰 + rAF 合帧，避免全量字符串重拼与强制同步回流。
 */
export function createUploadLogPanel({
  boxEl,
  countEl,
  copyBtn,
  clearBtn,
  onClear,
  onNotice,
  maxLines = 300
}) {
  let lines = [];
  let lastSeq = 0;
  let pendingReset = false;
  let pendingAppend = [];
  let rafId = 0;
  let dirtyWhileHidden = false;
  let renderedCount = -1;

  function scheduleFlush() {
    if (document.hidden) {
      dirtyWhileHidden = true;
      return;
    }
    if (rafId) return;
    rafId = requestAnimationFrame(flush);
  }

  function createLineNode(text) {
    const div = document.createElement("div");
    div.className = "upload-log-line";
    div.textContent = text;
    return div;
  }

  function flush() {
    rafId = 0;
    if (document.hidden) {
      dirtyWhileHidden = true;
      return;
    }
    dirtyWhileHidden = false;
    if (!boxEl) return;

    if (countEl && renderedCount !== lines.length) {
      renderedCount = lines.length;
      countEl.textContent = String(renderedCount);
    }

    if (!pendingReset && pendingAppend.length === 0) {
      return;
    }

    const atBottom =
      pendingReset || boxEl.scrollHeight - boxEl.scrollTop - boxEl.clientHeight < 28;

    if (pendingReset) {
      pendingReset = false;
      pendingAppend = [];
      const frag = document.createDocumentFragment();
      for (let i = 0; i < lines.length; i++) {
        frag.appendChild(createLineNode(lines[i]));
      }
      boxEl.replaceChildren(frag);
    } else if (pendingAppend.length > 0) {
      const batch = pendingAppend;
      pendingAppend = [];
      const frag = document.createDocumentFragment();
      for (let i = 0; i < batch.length; i++) {
        frag.appendChild(createLineNode(batch[i]));
      }
      boxEl.appendChild(frag);
      while (boxEl.childElementCount > maxLines) {
        boxEl.firstElementChild.remove();
      }
    }

    if (atBottom) {
      boxEl.scrollTop = boxEl.scrollHeight;
    }
  }

  function applyEvent(payload) {
    if (!payload) return;
    const seq = typeof payload.seq === "number" ? payload.seq : 0;
    const incoming = Array.isArray(payload.logs) ? payload.logs : [];
    const reset = Boolean(payload.reset);

    if (seq > 0 && seq < lastSeq && !reset) {
      return;
    }
    if (seq > 0 && seq === lastSeq && !reset) {
      return;
    }
    if (seq > 0) {
      lastSeq = seq;
    }

    if (reset) {
      lines = incoming.length > maxLines ? incoming.slice(incoming.length - maxLines) : [...incoming];
      pendingReset = true;
      pendingAppend = [];
      scheduleFlush();
      return;
    }

    if (incoming.length === 0) return;

    for (let i = 0; i < incoming.length; i++) {
      lines.push(incoming[i]);
    }
    if (lines.length > maxLines) {
      lines = lines.slice(lines.length - maxLines);
    }

    if (pendingReset) {
      // 待全量重绘时无需再缓存增量切片
      scheduleFlush();
      return;
    }

    if (incoming.length >= maxLines) {
      pendingReset = true;
      pendingAppend = [];
    } else {
      for (let i = 0; i < incoming.length; i++) {
        pendingAppend.push(incoming[i]);
      }
      if (pendingAppend.length > maxLines) {
        pendingReset = true;
        pendingAppend = [];
      }
    }
    scheduleFlush();
  }

  function clearLocal() {
    lines = [];
    pendingReset = true;
    pendingAppend = [];
    scheduleFlush();
  }

  function flushIfVisible() {
    if (!document.hidden && dirtyWhileHidden) {
      scheduleFlush();
    }
  }

  function bind() {
    clearBtn?.addEventListener("click", async (evt) => {
      evt.preventDefault();
      evt.stopPropagation();
      if (onClear) {
        await onClear().catch(() => {});
      }
      clearLocal();
    });

    copyBtn?.addEventListener("click", async (evt) => {
      evt.preventDefault();
      evt.stopPropagation();
      try {
        await navigator.clipboard.writeText(lines.join("\n"));
        onNotice?.("已复制全部上传日志");
      } catch (_) {
        onNotice?.("当前浏览器不支持剪贴板写入");
      }
    });
  }

  function destroy() {
    if (rafId) {
      cancelAnimationFrame(rafId);
      rafId = 0;
    }
  }

  return {
    bind,
    applyEvent,
    clearLocal,
    flushIfVisible,
    destroy
  };
}
