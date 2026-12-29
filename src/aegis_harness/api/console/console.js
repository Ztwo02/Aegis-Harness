import {
  button, byId, changes, el, icon, json, labels, ledger, phases,
  short, status, timeline, traceList,
} from "./view.js";

const storeKey = "aegis.console.recent.v1";
const validId = id => /^console-[a-f0-9]{32}$/.test(id);
const sessionUrl = () => "/sessions/" + activeId;
const panel = byId("panel");
const wait = ms => new Promise(resolve => setTimeout(resolve, ms));

let activeId = "";
let state;
let records = [];
let busy = false;
let pendingHash = null;

function show(title, ...contents) {
  byId("panel-title").textContent = title;
  byId("contents").replaceChildren(...contents);
  if (!panel.open) panel.showModal();
  byId("contents").scrollTop = 0;
}

byId("close").onclick = () => panel.close();
panel.addEventListener("click", event => {
  if (event.target !== panel) return;
  const rect = panel.getBoundingClientRect();
  if (event.clientX < rect.left || event.clientX > rect.right ||
      event.clientY < rect.top || event.clientY > rect.bottom) panel.close();
});

function copyButton(value, label) {
  const node = button("icon", async () => {
    try {
      await navigator.clipboard.writeText(value);
      node.replaceChildren(icon("check"));
      node.title = "已复制";
      setTimeout(() => {
        node.replaceChildren(icon("copy"));
        node.title = label;
      }, 1800);
    } catch {
      show("请手动复制", el("pre", "", value));
    }
  }, icon("copy"));
  node.title = label;
  node.setAttribute("aria-label", label);
  return node;
}

function historyItems() {
  try {
    return JSON.parse(localStorage.getItem(storeKey) || "[]")
      .filter(entry => validId(entry?.id) && Number.isFinite(entry.time));
  } catch {
    return [];
  }
}

function remember() {
  const entries = historyItems().filter(entry => entry.id !== activeId);
  entries.unshift({
    id: activeId, time: Date.now(), status: state?.status || "RUNNING",
    count: state?.summaries?.length,
  });
  try {
    localStorage.setItem(storeKey, JSON.stringify(entries.slice(0, 12)));
  } catch {
    // Private browsing can disallow local storage. This tab still has its URL.
  }
}

function showHistory() {
  const list = el("div", "choices");
  const entries = historyItems();
  if (!entries.length) list.append(el("p", "", "此浏览器还没有保存任务。"));
  for (const item of entries) {
    const title = item.count > 1 ? "批量修复负库存" : "负库存修复";
    const description = new Date(item.time).toLocaleString("zh-CN", { hour12: false });
    const link = button("choice", () => load(item.id),
      el("span", "", el("strong", "", title + " · " + item.id.slice(8, 16)),
        el("small", "", description)), el("span", "", labels[item.status] || "查看"), icon("chevron"));
    if (item.id === activeId) link.setAttribute("aria-current", "true");
    list.append(link);
  }
  show("历史任务", el("p", "summary", "最多保留此浏览器最近访问的 12 个任务。选择任务可读取最新进度。"), list);
}

function chooseScenario() {
  const entry = (scenario, title, note) => button("choice", () => create(scenario),
    el("span", "", el("strong", "", title), el("small", "", note)), icon("arrow"));
  show("新建任务",
    el("p", "summary", "每个任务使用独立的 SQLite 数据库。Agent 完成调查和试运行后，会停下来等你审批。"),
    el("div", "choices",
      entry("negative_inventory", "单条库存修复", "SKU-100 的库存为 −3，修复后验证订单完整性。"),
      entry("multi_sku_negative", "批量库存修复", "SKU-100 和 SKU-200 分步写入，分别核对执行结果。")));
}

function showPlan() {
  const data = { plan_hash: state.plan_hash, plan: state.plan, summaries: state.summaries };
  show("完整变更计划",
    el("p", "summary", "审批绑定本次会话、目标数据库、试运行结果、执行顺序和每步的行数上限。"),
    el("div", "spread", el("h3", "", "计划哈希 · SHA-256"), copyButton(state.plan_hash, "复制计划哈希")),
    el("pre", "", state.plan_hash),
    el("h3", "", "计划与试运行结果"), json(data));
}

function showTrace(selected) {
  const raw = el("a", "text", "原始 JSON", icon("external"));
  raw.href = sessionUrl() + "/trace";
  raw.target = "_blank";
  raw.rel = "noopener";
  const list = traceList(records, selected);
  show("完整执行轨迹", el("div", "spread",
    el("p", "summary", "按发生时间排列，共 " + records.length + " 个事件。"), raw), list);
  list.querySelector("[open]")?.scrollIntoView({ block: "center" });
}

function showEvidence() {
  const { inventory, audit, receipts, wal } = state.evidence;
  const rows = el("div", "evidence");
  rows.append(el("h3", "", "实际库存"), json(inventory));
  if (wal.length) {
    for (const entry of wal) {
      const record = audit.find(row => row.idempotency_key === entry.idempotency_key);
      const sku = state.summaries[entry.step_index].sku;
      rows.append(el("h3", "", sku + " · " + entry.status),
        el("p", "summary", `WAL 尝试 ${entry.attempts} 次，${record ? "已找到同一幂等键的审计记录" : "尚无匹配的审计记录"}。`),
        json({ wal: entry, audit: record || null }));
    }
  } else {
    rows.append(el("p", "", "尚未执行写入，WAL 里没有本次任务的记录。"));
  }
  if (state.approval) rows.append(el("h3", "", "审批记录"), json(state.approval));
  if (state.health) rows.append(el("h3", "", "健康检查"), json(state.health));
  show("执行证据", el("p", "summary", `SQLite 中有 ${receipts} 条写入凭证和 ${audit.length} 条审计记录。`), rows);
}

async function request(url, body) {
  const options = body === undefined ? {} : {
    method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body),
  };
  let response;
  try {
    response = await fetch(url, { ...options, cache: "no-store", signal: AbortSignal.timeout(20000) });
  } catch {
    throw new Error("未能连接本地服务。请确认服务仍在运行，再读取任务状态。");
  }
  if (response.status === 404) throw new Error("找不到这个任务。请检查工作目录，或新建一个任务。");
  if (response.status === 409) throw new Error("任务状态已变化，请重新读取后再操作。");
  if (!response.ok) throw new Error(`请求未完成（HTTP ${response.status}）。请重新读取状态。`);
  return response.json();
}

async function readState() {
  for (let i = 0; i < 80; i++) {
    const current = await request(sessionUrl());
    if (current.status !== "RUNNING") return current;
    await wait(150);
  }
  throw new Error("任务仍在运行，请稍后重新读取进度。");
}

// Stream the initial investigation. The persisted state and trace remain authoritative,
// including on refresh, when an event stream may no longer contain earlier events.
async function investigation() {
  if (!window.EventSource) return readState();
  const events = new EventSource(sessionUrl() + "/events?until_pause=true");
  events.addEventListener("phase.enter", event => {
    const { phase } = JSON.parse(event.data);
    if (phase === "PROPOSE_DRY_RUN") {
      phases(2);
      status("正在试运行");
    }
  });
  try {
    return await readState();
  } finally {
    events.close();
  }
}

async function readTrace() {
  for (let attempt = 0; attempt < 5; attempt++) {
    try {
      const trace = await request(sessionUrl() + "/trace");
      records = trace.records;
      if (trace.summary.status === state.status || !["DONE", "AWAITING_APPROVAL", "INTERRUPTED"].includes(state.status)) break;
    } catch {
      if (attempt === 4) return;
    }
    await wait(100);
  }
}

async function run(message, operation) {
  if (busy) return;
  busy = true;
  panel.close();
  byId("error").hidden = true;
  byId("workspace").setAttribute("aria-busy", "true");
  document.querySelectorAll(".toolbar button, #workspace button, #workspace input")
    .forEach(node => { node.disabled = true; });
  status(message);
  try {
    state = await operation();
    records = [];
    remember();
    await readTrace();
    render();
  } catch (error) {
    status("暂时无法操作", "stopped");
    byId("error").hidden = false;
    byId("error").querySelector("span").textContent = error.message;
    byId("retry").hidden = !activeId;
    byId("action").replaceChildren();
    byId("summary").textContent = "操作未确认，请核对当前任务状态。";
    (activeId ? byId("retry") : byId("new")).focus();
  } finally {
    busy = false;
    byId("workspace").setAttribute("aria-busy", "false");
    document.querySelectorAll(".toolbar button, #workspace button, #workspace input")
      .forEach(node => { node.disabled = false; });
    if (pendingHash !== null) {
      const next = pendingHash;
      pendingHash = null;
      openSession(next);
    }
  }
}

function selectSession(id) {
  activeId = id;
  state = null;
  records = [];
  history.replaceState(null, "", "#" + id);
  byId("session").replaceChildren("会话", el("code", "", short(id.slice(8))), copyButton(id, "复制会话 ID"));
}

function prepare() {
  phases(1);
  byId("title").textContent = "负库存修复";
  byId("work-title").textContent = "变更计划";
  byId("summary").textContent = "正在读取本地任务…";
  for (const id of ["plan", "trace", "ledger"]) byId(id).hidden = true;
  for (const id of ["change", "action", "timeline"]) byId(id).replaceChildren();
}

function create(scenario) {
  return run("正在调查", async () => {
    prepare();
    const result = await request("/console/sessions", { scenario });
    selectSession(result.session_id);
    remember();
    return investigation();
  });
}

function load(id) {
  return run("读取中", async () => {
    prepare();
    selectSession(id);
    return readState();
  });
}

function submit(body) {
  return run(body.feedback ? "重新调查中" : "执行中", async () => {
    phases(body.feedback ? 1 : 4);
    return request(sessionUrl() + "/approve", body);
  });
}

function revision() {
  const field = el("textarea");
  field.required = true;
  field.maxLength = 500;
  field.rows = 4;
  field.id = "revision";
  field.placeholder = "例如，请再次核对负库存记录和受影响的行数。";
  const label = el("label", "", "修改意见");
  label.htmlFor = field.id;
  const cancel = button("quiet", () => panel.close(), "取消");
  const send = el("button", "primary", "退回并重新调查");
  const form = el("form", "feedback", label, field,
    el("p", "summary", "演示模型会重新查询数据库并试运行。相同的数据可能生成相同的计划。"),
    el("div", "actions", cancel, send));
  field.oninput = () => field.setCustomValidity("");
  form.onsubmit = event => {
    event.preventDefault();
    const feedback = field.value.trim();
    if (feedback) submit({ feedback });
    else {
      field.setCustomValidity("请填写修改意见");
      field.reportValidity();
    }
  };
  show("退回修改", form);
  field.focus();
}

function approval() {
  const modes = [
    ["", "正常执行", "写入本次沙盒，随后检查负库存和订单外键。"],
    ["post_pending_pre_exec", "写入前中断", "记录 WAL 后暂停，恢复时检查库存是否已经写入。"],
    ["post_exec_pre_commit", "写入后中断", "库存写入后暂停，恢复时用凭证核对结果，避免重复写入。"],
  ];
  const controls = el("div", "segments");
  const hint = el("p", "hint", modes[0][2]);
  hint.id = "mode-description";
  hint.setAttribute("aria-live", "polite");
  const field = el("fieldset", "", el("legend", "", "执行方式"), controls, hint);
  const prior = state.feedback ? el("p", "feedback-note", "已按意见重新调查。上次反馈：" + state.feedback) : "";
  for (const [value, label, description] of modes) {
    const radio = el("input");
    radio.type = "radio";
    radio.name = "interrupt_at";
    radio.value = value;
    radio.checked = !value;
    radio.setAttribute("aria-describedby", hint.id);
    radio.onchange = () => { hint.textContent = description; };
    controls.append(el("label", "", radio, el("span", "", label)));
  }
  const approve = button("primary", () => {
    const point = controls.querySelector(":checked").value;
    const body = { plan_hash: state.plan_hash, approver: "本地操作员" };
    if (point) body.interrupt_at = point;
    submit(body);
  }, "批准并执行", icon("arrow"));
  approve.id = "approve";
  return el("div", "decision", prior, field, el("div", "actions",
    button("outline", revision, icon("back"), "退回修改"), approve));
}

function recovery() {
  const { receipts } = state.evidence;
  const explain = receipts
    ? "库存已变更，WAL 仍待确认。恢复时会先核对写入凭证，再决定是否重试。"
    : "库存尚未变更。恢复时会先核对写入凭证，确认未写入后再执行。";
  const resume = button("primary", () => run("正在对账", () => request(sessionUrl() + "/recover", {})),
    icon("resume"), "从检查点恢复");
  const expires = state.approval.expires_at;
  const until = new Date(expires).toLocaleTimeString("zh-CN", { hour12: false });
  const hint = Date.parse(expires) <= Date.now()
    ? "审批已过期，恢复时会重新校验审批。你也可以新建任务。"
    : "本次审批有效至 " + until + "。";
  return el("div", "decision", el("h3", "", "恢复前先对账"), el("p", "hint", explain),
    el("div", "actions", el("small", "", hint), resume));
}

function completion() {
  const reconcile = records.find(event => event.name === "wal.reconcile")?.attributes.outcome;
  const title = reconcile === "APPLIED" ? "已核对凭证，跳过重复写入"
    : reconcile === "NOT_APPLIED" ? "确认尚未写入，已重试成功" : "库存和订单验证通过";
  const health = state.health;
  const receipt = `${state.evidence.receipts} 条写入凭证，${health.negative_inventory} 条负库存，订单外键${health.foreign_key_violation ? "异常" : "正常"}。`;
  return el("div", "decision", el("h3", "success", icon("check"), title), el("p", "hint", receipt),
    el("div", "actions", button("outline", showEvidence, "核对执行证据"),
      button("primary", chooseScenario, icon("new"), "新建任务")));
}

function render() {
  const { status: result, summaries, evidence, plan_hash: hash } = state;
  const pending = result === "AWAITING_APPROVAL";
  const paused = result === "INTERRUPTED";
  const done = result === "DONE";
  const stopped = !pending && !done;
  const count = summaries?.length || 0;
  byId("title").textContent = count > 1 ? "批量修复负库存" : "负库存修复";
  status(labels[result] || "任务已停止", pending ? "pending" : done ? "done" : "stopped");
  phases(pending ? 3 : done ? 6 : state.approval ? 4 : 3, stopped);
  byId("work-title").textContent = pending ? "变更计划" : paused ? "中断现场" : done ? "执行结果" : "执行已停止";
  byId("summary").textContent = pending
    ? `检测到 ${count} 条负库存，计划将库存调整为 0。试运行已回滚。`
    : paused ? `第 ${Math.max(1, evidence.wal.length)} 步中断，实际库存见下表。`
    : done ? `已修复 ${count} 条负库存，所有写入均已确认。`
    : "本次任务无法继续，请查看停止原因和执行证据。";
  const change = byId("change");
  change.replaceChildren();
  if (count) change.append(changes(state));
  byId("plan").hidden = !hash;
  if (hash) {
    change.append(el("div", "hash", "计划哈希", el("code", "", short(hash)),
      copyButton(hash, "复制计划哈希")));
  }
  byId("action").replaceChildren(pending ? approval() : paused ? recovery() : done ? completion()
    : el("div", "decision", el("p", "hint", state.reason || "请查看完整 Trace。"),
      button("primary", chooseScenario, icon("new"), "新建任务")));
  byId("trace").hidden = !records.length;
  if (records.length) timeline(records, showTrace, summaries || []);
  else byId("timeline").replaceChildren(el("li", "hint", "轨迹暂不可用，请稍后刷新。"));
  ledger(evidence);
}

byId("history").onclick = showHistory;
byId("new").onclick = chooseScenario;
byId("plan").onclick = showPlan;
byId("trace").onclick = () => showTrace();
byId("ledger").onclick = showEvidence;
byId("retry").onclick = () => load(activeId);

// A pasted task URL can change just the fragment, without a document reload.
// Keep an in-flight decision bound to its original session until it finishes.
function openSession(id) {
  if (busy) {
    pendingHash = id;
  } else if (validId(id)) {
    load(id);
  } else if (!id || !activeId) {
    create("negative_inventory");
  } else {
    history.replaceState(null, "", "#" + activeId);
  }
}

window.addEventListener("hashchange", () => openSession(location.hash.slice(1)));
openSession(location.hash.slice(1));
