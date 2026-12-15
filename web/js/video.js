/**
 * MCAP 视频播放控制器。
 * 集中管理播放请求令牌、H.265 转码回退与媒体元素释放。
 */
export function createVideoController({ el, showError }) {
  let videoPlayToken = 0;
  let probeRequestController = null;

  function isPlayableTopic(topic) {
    return !String(topic || "").toLowerCase().includes("image_rect_raw");
  }

  function shortTopicName(topic) {
    const lower = topic.toLowerCase();
    if (lower === "/cam_head_f/stereo_color_l/video" || lower.includes("stereo_color_l") || lower.includes("left_color") || lower.includes("left_eye")) return "左眼";
    if (lower === "/cam_head_f/stereo_color_r/video" || lower.includes("stereo_color_r") || lower.includes("right_color") || lower.includes("right_eye")) return "右眼";
    if (lower === "/cam_arm_l/color/video" || lower.includes("cam_arm_l") || lower.includes("left_arm")) return "左手";
    if (lower === "/cam_arm_r/color/video" || lower.includes("cam_arm_r") || lower.includes("right_arm")) return "右手";
    if (lower.includes("head")) return "头部";
    return topic.split("/").filter(Boolean).slice(-2).join("/");
  }
  
  function stopVideoElements() {
    el.videoImage.onload = null;
    el.videoImage.onerror = null;
    el.videoImage.removeAttribute("src");
    el.videoImage.hidden = true;

    el.videoPlayer.onloadeddata = null;
    el.videoPlayer.onplaying = null;
    el.videoPlayer.onerror = null;
    el.videoPlayer.pause();
    el.videoPlayer.removeAttribute("src");
    el.videoPlayer.load();
    el.videoPlayer.hidden = true;
  }

  async function playItemTopic(item, topic) {
    const token = ++videoPlayToken;
    probeRequestController?.abort();
    probeRequestController = null;
    stopVideoElements();

    const finFiles = Array.isArray(item.finFiles) ? item.finFiles : [];
    if (finFiles.length === 0) {
      showError("该目录没有可播放的 FIN.mcap 文件。");
      return;
    }
    const fileName = finFiles.find((name) => name === "FIN.mcap") || finFiles[0];
    const filePath = item.path.replace(/[\\/]+$/, "") + (item.path.includes("\\") ? "\\" : "/") + fileName;
    const baseQuery = `file=${encodeURIComponent(filePath)}&topic=${encodeURIComponent(topic)}`;
    const controller = new AbortController();
    probeRequestController = controller;
    el.videoTitle.textContent = `${shortTopicName(topic)} · ${item.name}`;
    el.videoStatus.textContent = "正在探测 MCAP 视频格式…";
    if (!el.videoDialog.open) {
      el.videoDialog.showModal();
    }

    try {
      const resp = await fetch(`/api/video/probe?${baseQuery}`, {
        signal: controller.signal
      });
      const data = await resp.json().catch(() => ({}));
      if (token !== videoPlayToken) return;
      if (!resp.ok) {
        el.videoStatus.textContent = data.error || `视频探测失败 (${resp.status})`;
        return;
      }

      if (data.mode === "mp4") {
        const canPlayH265 = Boolean(
          el.videoPlayer.canPlayType('video/mp4; codecs="hvc1.1.6.L93.B0"') ||
          el.videoPlayer.canPlayType('video/mp4; codecs="hev1.1.6.L93.B0"')
        );
        let useTranscode = data.codec === "h265" && !canPlayH265 && Boolean(data.ffmpegAvailable);
        let retriedTranscode = useTranscode;

        const startMP4 = () => {
          const playUrl = useTranscode
            ? `/api/video/play?${baseQuery}&transcode=h264`
            : `/api/video/play?${baseQuery}`;
          el.videoImage.hidden = true;
          el.videoPlayer.hidden = false;
          el.videoStatus.textContent = useTranscode
            ? "浏览器不支持原生 H.265，正在转码为 H.264 播放…"
            : `正在加载 ${String(data.codec || "MP4").toUpperCase()} 视频…`;
          el.videoPlayer.onloadeddata = () => {
            if (token !== videoPlayToken) return;
            el.videoStatus.textContent = `正在播放：${topic} (${String(data.codec || "mp4").toUpperCase()})`;
          };
          el.videoPlayer.onplaying = () => {
            if (token !== videoPlayToken) return;
            el.videoStatus.textContent = `正在播放：${topic} (${String(data.codec || "mp4").toUpperCase()})`;
          };
          el.videoPlayer.onerror = () => {
            if (token !== videoPlayToken) return;
            if (data.codec === "h265" && !retriedTranscode && data.ffmpegAvailable) {
              retriedTranscode = true;
              useTranscode = true;
              startMP4();
              return;
            }
            el.videoStatus.textContent = data.codec === "h265" && !data.ffmpegAvailable
              ? "当前浏览器不支持 H.265/HEVC 硬解，且本机未检测到 ffmpeg 转码。"
              : `视频播放失败（schema: ${data.schema || "未知"}, codec: ${data.codec || "未知"}）。`;
          };
          el.videoPlayer.src = playUrl;
          el.videoPlayer.play().catch(() => {});
        };

        startMP4();
        return;
      }

      el.videoPlayer.hidden = true;
      el.videoImage.hidden = false;
      el.videoStatus.textContent = "正在读取 MCAP 图像流…";
      el.videoImage.onload = () => {
        if (token !== videoPlayToken) return;
        el.videoStatus.textContent = `正在播放：${topic} (${String(data.codec || "image").toUpperCase()})`;
      };
      el.videoImage.onerror = () => {
        if (token !== videoPlayToken) return;
        el.videoStatus.textContent = `图像流读取失败（schema: ${data.schema || "未知"}, encoding: ${data.encoding || "未知"}）。`;
      };
      el.videoImage.src = `/api/video/play?${baseQuery}`;
    } catch (err) {
      if (err.name === "AbortError" || token !== videoPlayToken) return;
      el.videoStatus.textContent = err.message || "视频探测请求失败";
    } finally {
      if (probeRequestController === controller) {
        probeRequestController = null;
      }
    }
  }

  // 关闭弹窗或安全退出时，使尚未完成的探测/播放回调失效并释放媒体连接。
  function cancel() {
    videoPlayToken++;
    probeRequestController?.abort();
    probeRequestController = null;
    stopVideoElements();
  }

  return {
    isPlayableTopic,
    shortTopicName,
    playItemTopic,
    stopVideoElements,
    cancel
  };
}
