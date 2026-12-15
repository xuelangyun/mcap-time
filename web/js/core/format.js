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
