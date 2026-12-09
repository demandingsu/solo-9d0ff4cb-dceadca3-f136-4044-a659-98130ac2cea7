"use strict";

const $ = (sel) => document.querySelector(sel);
const $$ = (sel) => Array.from(document.querySelectorAll(sel));

const STATE_TEXT = {
  pending_receipt: ["待补交", "pending_receipt"],
  pending_reclaim: ["已归档·待回收", "pending_reclaim"],
  archived: ["正文已回收", "archived"],
};

function fmtBytes(n) {
  if (n == null) return "-";
  const units = ["B", "KiB", "MiB", "GiB", "TiB"];
  let v = Number(n), i = 0;
  while (v >= 1024 && i < units.length - 1) { v /= 1024; i++; }
  return v.toFixed(i === 0 ? 0 : 2) + " " + units[i];
}

function esc(s) {
  return String(s ?? "").replace(/[&<>"']/g, (c) => ({
    "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;",
  }[c]));
}

async function api(path, opts) {
  const resp = await fetch(path, opts);
  const text = await resp.text();
  let data = null;
  try { data = text ? JSON.parse(text) : null; } catch (e) { /* noop */ }
  if (!resp.ok) {
    throw new Error((data && data.error) || ("HTTP " + resp.status));
  }
  return data;
}

// ---------------------------------------------------------------- 标签切换
$$(".tab").forEach((btn) => {
  btn.addEventListener("click", () => {
    $$(".tab").forEach((b) => b.classList.toggle("active", b === btn));
    $$(".panel").forEach((p) =>
      p.classList.toggle("active", p.id === "tab-" + btn.dataset.tab));
    refreshAll();
  });
});

// ---------------------------------------------------------------- 概览
async function loadOverview() {
  const o = await api("/api/overview");
  const pendingReclaim = o.bodies_present - o.need_resubmit;
  $("#overview").innerHTML = [
    `<span class="chip">WAL 占用 <b>${fmtBytes(o.wal_bytes_on_disk)}</b></span>`,
    `<span class="chip">活动段 <b>${fmtBytes(o.active_segment_bytes)}</b> / ${fmtBytes(o.segment_size_limit)}</span>`,
    `<span class="chip">波形帧 <b>${o.waveform_frames}</b></span>`,
    `<span class="chip">已归档待回收 <b>${pendingReclaim}</b></span>`,
    `<span class="chip">待补交版次 <b>${o.need_resubmit}</b></span>`,
    `<span class="chip">回执 <b>${o.receipts}</b></span>`,
    `<span class="chip">已回收正文 <b>${o.bodies_reclaimed}</b></span>`,
    o.reclaim_running ? `<span class="chip badge pending_reclaim">回收进行中</span>` : "",
  ].join("");
}

// ---------------------------------------------------------------- 上传
$("#upload-form").addEventListener("submit", async (ev) => {
  ev.preventDefault();
  const form = ev.target;
  const out = $("#upload-result");
  out.textContent = "上传中…";
  try {
    const fd = new FormData(form);
    const data = await api("/api/upload", { method: "POST", body: fd });
    const e = data.entry;
    out.textContent =
      `收件确认成功\nentry_id : ${e.id}\n批号/版次: ${e.batch} / ${e.revision}\n` +
      `SHA-256 : ${e.sha256}\n字节数  : ${e.size}\n时间    : ${e.received_at}`;
    form.reset();
    refreshAll();
  } catch (err) {
    out.textContent = "上传失败: " + err.message;
  }
});

// ---------------------------------------------------------------- 批号版次
async function loadBatches() {
  const rows = await api("/api/batches");
  $("#batches-body").innerHTML = rows.map((r) => {
    const [txt, cls] = STATE_TEXT[r.state] || [r.state, ""];
    return `<tr>
      <td>${esc(r.batch)}</td>
      <td>${esc(r.revision)}</td>
      <td>
        <span class="badge ${cls}">${txt}</span>
        ${r.need_resubmit ? '<span class="badge need">待补交</span>' : ""}
      </td>
      <td><code>${esc(r.sha256)}</code></td>
      <td>${fmtBytes(r.size)}</td>
      <td>${esc(r.received_at)}</td>
      <td>${r.body_present
        ? `<a class="dl" href="/api/download/${r.latest_entry_id}">下载</a>`
        : '<span class="gone">正文已回收</span>'}</td>
    </tr>`;
  }).join("") || '<tr><td colspan="7" class="hint">暂无数据</td></tr>';
}

// ---------------------------------------------------------------- 波形明细
async function loadWaveforms() {
  const rows = await api("/api/waveforms");
  $("#waveforms-body").innerHTML = rows.map((r) => {
    const [txt, cls] = STATE_TEXT[r.state] || [r.state, ""];
    return `<tr>
      <td>${esc(r.batch)}</td>
      <td>${esc(r.revision)}</td>
      <td>${esc(r.filename)}</td>
      <td><code>${esc(r.sha256)}</code></td>
      <td>${fmtBytes(r.size)}</td>
      <td>${esc(r.received_at)}</td>
      <td><span class="badge ${cls}">${txt}</span>${r.tombstoned_at
        ? `<div class="gone">${esc(r.tombstoned_at)}</div>` : ""}</td>
      <td>${r.body_present
        ? `<a class="dl" href="/api/download/${r.id}">下载</a>`
        : '<span class="gone">仅元数据</span>'}</td>
    </tr>`;
  }).join("") || '<tr><td colspan="8" class="hint">暂无数据</td></tr>';
}

// ---------------------------------------------------------------- 回执
$("#receipt-form").addEventListener("submit", async (ev) => {
  ev.preventDefault();
  const form = ev.target;
  const out = $("#receipt-result");
  const payload = {
    batch: form.batch.value.trim(),
    revision: form.revision.value.trim(),
    sha256: form.sha256.value.trim().toLowerCase(),
    archive_id: form.archive_id.value.trim(),
  };
  try {
    const data = await api("/api/receipts", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    out.textContent = "回执已确认并落盘:\n" + JSON.stringify(data.receipt, null, 2);
    form.reset();
    refreshAll();
  } catch (err) {
    out.textContent = "录入失败: " + err.message;
  }
});

async function loadReceipts() {
  const rows = await api("/api/receipts");
  $("#receipts-body").innerHTML = rows.map((r) => `<tr>
    <td>${esc(r.batch)}</td>
    <td>${esc(r.revision)}</td>
    <td><code>${esc(r.sha256)}</code></td>
    <td>${esc(r.archive_id)}</td>
    <td>${esc(r.logged_at)}</td>
  </tr>`).join("") || '<tr><td colspan="5" class="hint">暂无回执</td></tr>';
}

// ---------------------------------------------------------------- 回收
$("#reclaim-btn").addEventListener("click", async () => {
  const btn = $("#reclaim-btn");
  btn.disabled = true;
  try {
    await api("/api/reclaim", { method: "POST" });
  } catch (err) {
    alert("发起回收失败: " + err.message);
  } finally {
    btn.disabled = false;
    loadReclaim();
  }
});

async function loadReclaim() {
  const [job, events] = await Promise.all([
    api("/api/reclaim"), api("/api/events"),
  ]);
  const box = $("#reclaim-status");
  if (!job) {
    box.innerHTML = '<p class="hint">尚未执行过回收。</p>';
  } else {
    const running = job.state === "running";
    const pct = job.matched_frames
      ? Math.min(100, Math.round((job.removed_frames / job.matched_frames) * 100))
      : 100;
    box.innerHTML = `<div class="job">
      <div>任务 <code>${esc(job.job_id)}</code> · 状态 <b>${esc(job.state)}</b>
        ${running ? ` <span class="pct">（${pct}%）</span>` : ""}</div>
      <div>开始 ${esc(job.started_at || "-")}　结束 ${esc(job.finished_at || "-")}</div>
      <div>匹配回执帧 ${job.matched_frames ?? "-"} · 实际移除正文帧
        <b>${job.removed_frames ?? 0}</b> · 扫描段 ${job.scanned_segments ?? 0}</div>
      <div>实际释放日志字节：<span class="big">${fmtBytes(job.freed_bytes || 0)}</span>
        （${job.freed_bytes || 0} 字节，按各段压缩前后差值合计）</div>
      ${job.error ? `<div style="color:var(--bad)">错误：${esc(job.error)}</div>` : ""}
      ${job.note ? `<div class="hint">${esc(job.note)}</div>` : ""}
    </div>`;
  }
  $("#events-body").innerHTML = events.slice().reverse().map((e) => {
    const detail = {...e};
    delete detail.type; delete detail.at;
    return `<tr><td>${esc(e.at || "")}</td><td>${esc(e.type)}</td>
      <td><code>${esc(JSON.stringify(detail, null, 0))}</code></td></tr>`;
  }).join("") || '<tr><td colspan="3" class="hint">暂无事件</td></tr>';
}

// ---------------------------------------------------------------- 统一刷新
let refreshTimer = null;
async function refreshAll() {
  try {
    await Promise.all([
      loadOverview(),
      loadBatches(),
      loadWaveforms(),
      loadReceipts(),
      loadReclaim(),
    ]);
  } catch (err) {
    console.error(err);
  }
  const o = await api("/api/overview").catch(() => ({ reclaim_running: false }));
  clearInterval(refreshTimer);
  if (o.reclaim_running) {
    refreshTimer = setInterval(refreshAll, 1500);
  }
}

refreshAll();
setInterval(loadOverview, 5000);
