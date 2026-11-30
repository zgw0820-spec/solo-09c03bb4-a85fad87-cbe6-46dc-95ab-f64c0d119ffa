const PHASE_LABEL = {
  running: "运行中",
  terminating: "退出中（仍占用）",
  exited: "已退出",
  waiting: "等待抢占落位",
};

const KIND_LABEL = {
  existing: "预置 Pod",
  normal: "普通新 Pod",
  preemptor: "抢占方",
};

let currentState = null;

async function api(path, options = {}) {
  const res = await fetch(path, {
    headers: { "Content-Type": "application/json" },
    ...options,
  });
  const body = await res.json().catch(() => ({}));
  if (!res.ok) {
    throw new Error(body.detail || `请求失败（${res.status}）`);
  }
  return body;
}

function toast(message, ok = true) {
  const el = document.getElementById("toast");
  el.textContent = message;
  el.className = `toast ${ok ? "ok" : "err"}`;
  clearTimeout(toast._t);
  toast._t = setTimeout(() => el.classList.add("hidden"), 3200);
}

function render() {
  const s = currentState;
  if (!s) return;

  // ---- 节点概况 ----
  const n = s.node;
  document.getElementById("node-name").textContent = n.name;
  document.getElementById("node-numbers").textContent =
    `容量 ${n.capacity} 核 · 占用 ${n.used} · 预留 ${n.reserved} · 余量 ${n.free - n.reserved}`;

  const bar = document.getElementById("capacity-bar");
  bar.innerHTML = "";
  const segments = [
    { label: `占用 ${n.used}`, value: n.used, cls: "seg-used" },
    { label: `预留 ${n.reserved}`, value: n.reserved, cls: "seg-reserved" },
    { label: `可用 ${n.free - n.reserved}`, value: n.free - n.reserved, cls: "seg-free" },
  ];
  for (const seg of segments) {
    const div = document.createElement("div");
    div.className = `seg ${seg.cls}`;
    div.style.flex = seg.value;
    div.textContent = seg.value > 0 ? seg.label : "";
    bar.appendChild(div);
  }

  // ---- Pod 表 ----
  const tbody = document.getElementById("pod-tbody");
  tbody.innerHTML = "";
  for (const pod of s.pods) {
    const tr = document.createElement("tr");
    tr.innerHTML = `
      <td>${pod.id}</td>
      <td>${pod.cpu_request} 核</td>
      <td>${pod.priority}</td>
      <td class="kind-${pod.kind}">${KIND_LABEL[pod.kind] || pod.kind}</td>
      <td><span class="badge badge-${pod.phase}">${PHASE_LABEL[pod.phase] || pod.phase}</span></td>`;
    tbody.appendChild(tr);
  }

  // ---- 抢占流程 ----
  const body = document.getElementById("preemption-body");
  const p = s.preemption;
  if (!p) {
    body.innerHTML = '<p class="empty">当前没有进行中的抢占。提交一个放不进节点的高优先级 Pod 即可发起。</p>';
  } else {
    const statusText = p.status === "waiting" ? "等待名单退出（容量预留中）" : "已撤回（预留已释放，名单继续退出）";
    let html = `
      <div class="preemptor-line">
        抢占方 <strong>${p.preemptor_pod_id}</strong>：CPU ${p.cpu_request} 核，优先级 ${p.priority}
        <span class="tag tag-${p.status}">${statusText}</span>
      </div>
      <ul class="victim-list">`;
    for (const v of p.victims) {
      let actions;
      if (v.completed) {
        actions = '<span class="badge badge-exited">已退出</span>';
      } else if (v.confirmed) {
        actions = `
          <span class="badge badge-terminating">退出中，仍占用</span>
          <button class="btn btn-danger btn-sm" data-action="complete" data-victim="${v.pod_id}">完成退出</button>`;
      } else {
        actions = `
          <span class="badge badge-running">待退出</span>
          <button class="btn btn-warn btn-sm" data-action="confirm" data-victim="${v.pod_id}">确认退出</button>`;
      }
      html += `
        <li>
          <div class="victim-meta"><strong>${v.pod_id}</strong></div>
          <div class="victim-actions">${actions}</div>
        </li>`;
    }
    html += "</ul>";
    if (p.status === "waiting") {
      html += `<button class="btn btn-danger" id="withdraw-btn">撤回抢占方（立即释放预留）</button>`;
    }
    body.innerHTML = html;

    body.querySelectorAll("button[data-action]").forEach((btn) => {
      btn.addEventListener("click", () => victimAction(btn.dataset.action, btn.dataset.victim));
    });
    const wb = document.getElementById("withdraw-btn");
    if (wb) wb.addEventListener("click", withdrawPreemption);
  }

  // ---- 日志 ----
  const log = document.getElementById("event-log");
  log.innerHTML = "";
  for (const ev of [...s.events].reverse()) {
    const li = document.createElement("li");
    li.innerHTML = `<span class="time">${ev.time.slice(11, 19)}</span>${ev.message}`;
    log.appendChild(li);
  }
}

async function refresh() {
  try {
    currentState = await api("/api/state");
    render();
  } catch (err) {
    toast(err.message, false);
  }
}

async function victimAction(action, victimId) {
  if (!currentState?.preemption) return;
  const preemptorId = currentState.preemption.preemptor_pod_id;
  try {
    const result = await api(`/api/preemptions/${preemptorId}/${action}`, {
      method: "POST",
      body: JSON.stringify({ victim_pod_id: victimId }),
    });
    if (action === "confirm") toast(`已确认 ${victimId} 退出，完成退出前仍占用 CPU`);
    if (action === "complete") {
      toast(result.flow_finished ? `${victimId} 已退出，名单完成，抢占方自动落位` : `${victimId} 已退出并释放 CPU`);
    }
    await refresh();
  } catch (err) {
    toast(err.message, false);
  }
}

async function withdrawPreemption() {
  if (!currentState?.preemption) return;
  const preemptorId = currentState.preemption.preemptor_pod_id;
  try {
    await api(`/api/preemptions/${preemptorId}/withdraw`, { method: "POST" });
    toast("已撤回：预留容量立即释放，名单上的 Pod 继续退出流程");
    await refresh();
  } catch (err) {
    toast(err.message, false);
  }
}

document.getElementById("submit-form").addEventListener("submit", async (e) => {
  e.preventDefault();
  const cpu = Number(document.getElementById("cpu-input").value);
  const priority = Number(document.getElementById("priority-input").value);
  try {
    const result = await api("/api/pods", {
      method: "POST",
      body: JSON.stringify({ cpu_request: cpu, priority }),
    });
    if (result.action === "placed") toast(`${result.pod.id} 已直接落位`);
    else toast(`已发起抢占：待退出名单 ${result.victim_ids.join("、")}，容量已预留`, false);
    await refresh();
  } catch (err) {
    toast(err.message, false);
  }
});

document.getElementById("reset-btn").addEventListener("click", async () => {
  await api("/api/reset", { method: "POST" });
  toast("演练已重置为初始两个 Pod");
  refresh();
});

refresh();
setInterval(refresh, 2000);
