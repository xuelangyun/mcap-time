/**
 * 跨页面复用的安全表格 DOM 构建函数。
 * 统一使用 textContent 写入文本，避免将接口数据解释为 HTML。
 */

export function createTableCell(row, label, className = "") {
  const cell = document.createElement("td");
  cell.dataset.label = label;
  if (className) cell.className = className;
  row.appendChild(cell);
  return cell;
}

export function createPlainHeaderCell(label, className = "") {
  const th = document.createElement("th");
  th.scope = "col";
  if (className) th.className = className;
  th.textContent = label;
  return th;
}
