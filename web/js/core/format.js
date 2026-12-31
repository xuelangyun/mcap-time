/**
 * 前端跨页面复用的时长与文件大小格式化函数。
 */

// 将纳秒时长格式化为 HH:MM:SS。
export function formatHMS(ns) {
  const totalSec = Math.max(0, Math.round(ns / 1e9));
  const hours = Math.floor(totalSec / 3600);
  const mins = Math.floor((totalSec % 3600) / 60);
  const secs = totalSec % 60;
  const hh = String(hours).padStart(2, "0");
  const mm = String(mins).padStart(2, "0");
  const ss = String(secs).padStart(2, "0");
  return `${hh}:${mm}:${ss}`;
}

// 将字节数格式化为便于阅读的单位。
export function formatBytes(bytes) {
  const units = ["B", "KB", "MB", "GB", "TB"];
  let val = bytes;
  let idx = 0;
  while (val >= 1024 && idx < units.length - 1) {
    val /= 1024;
    idx++;
  }
  return `${val.toFixed(idx === 0 ? 0 : 2)} ${units[idx]}`;
}

// 将预计剩余秒数格式化为紧凑中文时长（数据上传与网盘上传共用）。
export function formatETA(sec) {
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

// 将预计完成时间戳（Unix 毫秒）格式化为本地时刻（今天 HH:MM / 明日 HH:MM / MM-DD HH:MM）。
export function formatFinishClock(unixMs) {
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
