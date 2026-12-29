// Use DOM text nodes for all values from the API, including reviewer feedback.
export const byId = id => document.getElementById(id);

export function el(tag, className, ...children) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  node.append(...children);
  return node;
}

export function icon(name) {
  const svg = document.createElementNS("http://www.w3.org/2000/svg", "svg");
  const use = document.createElementNS(svg.namespaceURI, "use");
  use.setAttribute("href", "#i-" + name);
  svg.append(use);
  svg.setAttribute("aria-hidden", "true");
  return svg;
}

export function button(style, action, ...children) {
  const node = el("button", style, ...children);
  node.type = "button";
  node.addEventListener("click", action);
  return node;
}

export const short = value => value.slice(0, 10) + "…" + value.slice(-8);
export const json = data => el("pre", "", JSON.stringify(data, null, 2));
const clock = new Intl.DateTimeFormat("zh-CN", {
  hour: "2-digit", minute: "2-digit", second: "2-digit", hourCycle: "h23",
});
const stages = ["调查异常", "试运行", "人工审批", "执行写入", "结果验证"];

export const labels = {
  RUNNING: "正在运行", AWAITING_APPROVAL: "等待审批", INTERRUPTED: "执行中断",
  DONE: "已完成", HARD_REJECT: "审批失效", FAILED: "任务失败",
  NEEDS_RECONCILIATION: "待人工核对",
};

export function status(text, tone = "") {
  const node = byId("status");
  node.className = "flag " + tone;
  const glyph = { pending: "clock", done: "check", stopped: "alert" }[tone];
  node.replaceChildren(glyph ? icon(glyph) : el("i", "spinner"), text);
}

export function phases(current, stopped = false) {
  const nodes = stages.map((title, index) => {
    const stage = index + 1;
    const state = stage < current ? "passed" : stage === current ? "active" : "";
    const marker = el("span", "", state === "passed" ? icon("check") : String(stage));
    const node = el("li", state, marker, title);
    if (state === "active") {
      node.setAttribute("aria-current", "step");
      node.classList.toggle("blocked", stopped);
    }
    return node;
  });
  byId("phases").replaceChildren(...nodes);
}

function number(value, styled) {
  const tone = value < 0 ? "negative" : "positive";
  return el("td", styled ? "quantity " + tone : "quantity", String(value).replace("-", "−"));
}

export function changes(state) {
  const approval = state.status === "AWAITING_APPROVAL";
  const header = ["商品编号", approval ? "当前库存" : "原库存", "",
    approval ? "目标库存" : "实际库存", approval ? "影响行数" : "WAL"];
  const table = el("table", "inventory",
    el("thead", "", el("tr", "", ...header.map(label => el("th", "", label)))));
  const body = el("tbody");
  const { inventory, wal } = state.evidence;
  state.summaries.forEach(({ sku, before, after, rows_affected }, index) => {
    const actual = inventory.find(row => row.sku === sku).quantity;
    const entry = wal.find(row => row.step_index === index);
    const finalCell = approval
      ? el("td", "affected", rows_affected + " 行")
      : el("td", "wal " + (entry?.status || ""), entry?.status || "未开始");
    body.append(el("tr", "", el("td", "sku", sku), number(before, true),
      el("td", "arrow", icon("arrow")), number(approval ? after : actual, true), finalCell));
  });
  table.append(body);
  return table;
}

function describe(event, summaries) {
  const { name, attributes: data } = event;
  const tools = {
    inspect_schema: "检查表结构",
    run_readonly_sql: "查询负库存",
    dry_run_sql_fix: "模拟修复并回滚",
    submit_plan: "生成变更计划",
    run_health_check: "检查库存和订单",
  };
  const outcomes = {
    APPLIED: "凭证已存在，跳过重复写入",
    NOT_APPLIED: "确认未写入，允许重试",
    UNKNOWN: "写入结果不确定",
  };
  const events = {
    "approval.requested": "等待人工审批",
    "wal.pending": data.retry ? "重新尝试写入" : "登记待写入步骤",
    "wal.committed": "确认写入结果",
    "wal.reconcile": outcomes[data.outcome],
    "wal.cached": "复用已提交的结果",
    "demo.interrupted": data.point === "post_exec_pre_commit" ? "写入后中断" : "写入前中断",
    "run.done": "验证通过",
    "run.stopped": "执行已停止",
    "security.audit": "安全检查拦截",
  };
  if (name === "tool.end") {
    if (data.tool === "dry_run_sql_fix" && summaries.length > 1) {
      const index = /^preview-(\d+)$/.exec(data.call_id)?.[1];
      if (summaries[index]) return [summaries[index].sku + " 试运行已回滚", data.tool];
    }
    return [tools[data.tool] || data.tool, data.tool];
  }
  if (events[name] && summaries.length > 1 && summaries[data.step_index]) {
    return [summaries[data.step_index].sku + " · " + events[name], data.outcome || name];
  }
  if (events[name]) return [events[name], data.outcome || name];
  return null;
}

export function timeline(records, openTrace, summaries) {
  const items = [];
  records.forEach((event, index) => {
    const copy = describe(event, summaries);
    if (!copy) return;
    const [title, detail] = copy;
    const when = el("time", "", clock.format(new Date(event.timestamp)));
    when.dateTime = event.timestamp;
    const label = el("span", "event-text", el("strong", "", title), el("code", "", detail));
    const row = button("event", () => openTrace(index), label, when);
    row.setAttribute("aria-label", title + "，查看事件详情");
    const item = el("li", "", row);
    item.dataset.event = event.name;
    items.push(item);
  });
  byId("timeline").replaceChildren(...items.slice(-5));
}

export function ledger(evidence) {
  const { wal, receipts, audit } = evidence;
  const count = wal.filter(row => row.status === "COMMITTED").length;
  const walText = wal.length ? count + "/" + wal.length + " 已确认" : "未写入";
  const target = byId("ledger");
  target.hidden = false;
  target.replaceChildren(
    el("span", "", "WAL", el("b", "", walText)),
    el("span", "", "写入凭证", el("b", "", String(receipts))),
    el("span", "", "审计记录", el("b", "", String(audit.length))),
    icon("chevron"),
  );
  target.setAttribute("aria-label", "查看执行证据，" + target.innerText);
}

export function traceList(records, selected) {
  const list = el("div", "trace-list");
  records.forEach(({ name, timestamp, phase, attributes, span_id }, index) => {
    const summary = el("summary", "",
      el("time", "", clock.format(new Date(timestamp))), el("code", "", name), icon("chevron"));
    const row = el("details", "", summary, json({ phase, span_id, attributes }));
    if (index === selected) row.open = true;
    list.append(row);
  });
  return list;
}
