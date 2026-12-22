/**
 * 批量质检纯逻辑工具：目录名时间戳排序、任务过滤、队列出队与偏好读写（零 DOM 依赖）。
 */

export const STORAGE_SLOTS_KEY = "mcap-time:qc-slots";
export const STORAGE_RATE_KEY = "mcap-time:qc-rate";
export const VALID_SLOTS = [1, 2, 3, 4];
export const VALID_RATES = [1, 1.5, 2, 3, 4, 6, 8];
export const BATCH_ENTER_COOLDOWN_MS = 500;

const RE_EPISODE_TS = /^(\d{4})(\d{2})(\d{2})_(\d{2})(\d{2})(\d{2})(?:_(\d{3}))?(?:$|_)/;

export function extractTaskName(ep) {
  const id = String(ep?.id || "");
  const slash = id.indexOf("/");
  return slash > 0 ? id.slice(0, slash) : "";
}

export function extractFolderTimestampKey(ep) {
  const id = String(ep?.id || "");
  const folder = id.includes("/") ? id.slice(id.lastIndexOf("/") + 1) : id;
  const m = RE_EPISODE_TS.exec(folder);
  if (!m) return "";
  return `${m[1]}${m[2]}${m[3]}${m[4]}${m[5]}${m[6]}${m[7] || "000"}`;
}

export function compareEpisodesByTimeAsc(a, b) {
  const ta = extractFolderTimestampKey(a);
  const tb = extractFolderTimestampKey(b);
  if (ta && tb && ta !== tb) return ta < tb ? -1 : 1;
  if (ta && !tb) return -1;
  if (!ta && tb) return 1;
  return String(a?.id || "").localeCompare(String(b?.id || ""));
}

export function joinFilePath(dir, fileName) {
  const cleanDir = String(dir || "").replace(/[\\/]+$/, "");
  const sep = cleanDir.includes("\\") ? "\\" : "/";
  return `${cleanDir}${sep}${fileName}`;
}

export function readStoredNumber(key, validList, fallback) {
  try {
    const raw = Number(localStorage.getItem(key));
    if (validList.includes(raw)) return raw;
  } catch (_) {
    // 忽略隐私模式存储限制
  }
  return fallback;
}

export function writeStoredNumber(key, value) {
  try {
    localStorage.setItem(key, String(value));
  } catch (_) {
    // 忽略存储限制
  }
}

function isEpisodeEligible(ep, { scopeMode, taskFilter, isEpisodeReserved }) {
  if (!ep || ep.uploaded || ep.error || !ep.fileName) return false;
  if (isEpisodeReserved?.(ep.id)) return false;
  if (taskFilter && extractTaskName(ep) !== taskFilter) return false;
  if (scopeMode === "pending" && ep.status !== "pending") return false;
  return true;
}

export function collectTaskCounts(episodes, { scopeMode, isEpisodeReserved }) {
  const taskCounts = new Map();
  for (const ep of episodes || []) {
    if (!isEpisodeEligible(ep, { scopeMode, taskFilter: "", isEpisodeReserved })) continue;
    const task = extractTaskName(ep);
    if (task) taskCounts.set(task, (taskCounts.get(task) || 0) + 1);
  }
  return taskCounts;
}

export function filterCandidates(episodes, { scopeMode, taskFilter, isEpisodeReserved }) {
  return (episodes || [])
    .filter((ep) => isEpisodeEligible(ep, { scopeMode, taskFilter, isEpisodeReserved }))
    .sort(compareEpisodesByTimeAsc);
}

export function popNextEpisodeFromQueue(
  queue,
  episodes,
  { activeIds, skippedIds, scopeMode, taskFilter, isEpisodeReserved }
) {
  const latestMap = new Map((episodes || []).map((ep) => [ep.id, ep]));
  while (queue.length > 0) {
    const candidateId = queue.shift();
    if (activeIds.has(candidateId) || skippedIds.has(candidateId)) continue;
    const ep = latestMap.get(candidateId);
    if (!isEpisodeEligible(ep, { scopeMode, taskFilter, isEpisodeReserved })) continue;
    return ep;
  }
  return null;
}

export function peekNextBatchFilesFromQueue(
  queue,
  episodes,
  limit,
  { activeIds, skippedIds, scopeMode, taskFilter, isEpisodeReserved }
) {
  const latestMap = new Map((episodes || []).map((ep) => [ep.id, ep]));
  const files = [];
  for (const candidateId of queue) {
    if (files.length >= limit) break;
    if (activeIds.has(candidateId) || skippedIds.has(candidateId)) continue;
    const ep = latestMap.get(candidateId);
    if (!isEpisodeEligible(ep, { scopeMode, taskFilter, isEpisodeReserved })) continue;
    files.push(joinFilePath(ep.directory, ep.fileName));
  }
  return files;
}
