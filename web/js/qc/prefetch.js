/**
 * 独立的同时质检下一批视频预热控制器（面向 SSD 场景）。
 * 在当前批次播放期间（已命中内存缓存、磁盘空闲）静默预热下一批左眼视频到服务端内存缓存，
 * 使整批自动切入下一批时实现近零等待秒开；弹窗关闭或切换条件时立即取消在途预热。
 */

const PREFETCH_DEBOUNCE_MS = 350;

export function createQCPrefetcher() {
  let debounceTimer = null;
  let lastSignature = "";
  let inFlightController = null;

  function detectPreferredTranscode() {
    try {
      const probeVideo = document.createElement("video");
      const canPlayH265 = Boolean(
        probeVideo.canPlayType('video/mp4; codecs="hvc1.1.6.L93.B0"') ||
        probeVideo.canPlayType('video/mp4; codecs="hev1.1.6.L93.B0"')
      );
      return canPlayH265 ? "" : "h264";
    } catch (_) {
      return "";
    }
  }

  function schedule(filePaths) {
    const clean = (Array.isArray(filePaths) ? filePaths : [])
      .map((p) => String(p || "").trim())
      .filter(Boolean);
    if (clean.length === 0) {
      return;
    }
    const sig = clean.join("|");
    if (sig === lastSignature) {
      return;
    }
    if (debounceTimer) {
      clearTimeout(debounceTimer);
    }
    debounceTimer = setTimeout(() => {
      debounceTimer = null;
      lastSignature = sig;
      if (inFlightController) {
        inFlightController.abort();
      }
      const controller = new AbortController();
      inFlightController = controller;
      fetch("/api/qc/prefetch", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          files: clean,
          transcode: detectPreferredTranscode()
        }),
        signal: controller.signal
      }).catch(() => {
        // 预热为纯性能优化，静默忽略中止或瞬时异常
      });
    }, PREFETCH_DEBOUNCE_MS);
  }

  function cancel({ beacon = false, all = false } = {}) {
    if (debounceTimer) {
      clearTimeout(debounceTimer);
      debounceTimer = null;
    }
    lastSignature = "";
    if (inFlightController) {
      inFlightController.abort();
      inFlightController = null;
    }
    const cancelUrl = all ? "/api/qc/prefetch/cancel?all=1" : "/api/qc/prefetch/cancel";
    if (beacon && typeof navigator !== "undefined" && typeof navigator.sendBeacon === "function") {
      try {
        if (navigator.sendBeacon(cancelUrl)) {
          return;
        }
      } catch (_) {
        // 回退到 keepalive fetch
      }
    }
    fetch(cancelUrl, {
      method: "POST",
      keepalive: Boolean(beacon)
    }).catch(() => {});
  }

  return {
    schedule,
    cancel
  };
}
