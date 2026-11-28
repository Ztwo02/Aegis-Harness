"""Single-file self-contained interactive HTML trace waterfall viewer."""

from __future__ import annotations

import html
import json
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from .tracer import TraceRecord, load_trace, summarize_trace


def _category(name: str) -> str:
    if name == "security.audit" or name.endswith(".stopped"):
        return "security"
    if name.startswith("wal."):
        return "wal"
    if name.startswith("tool."):
        return "tool"
    if name.startswith(("turn.", "llm.", "model.")):
        return "llm"
    if name.startswith("context."):
        return "context"
    if name.startswith("approval.") or name == "run.done":
        return "approval"
    return "phase"


def render_trace_html(records: Sequence[TraceRecord], *, title: str | None = None) -> str:
    summary = summarize_trace(records)
    t0 = records[0].timestamp
    total_ms = max(summary.total_duration_ms, 1.0)
    rows_payload: list[dict[str, Any]] = []
    for index, rec in enumerate(records):
        offset_ms = round(max(0.0, (rec.timestamp - t0).total_seconds() * 1000.0), 2)
        dur_ms = round(rec.duration_ms, 2) if rec.duration_ms is not None else 0.0
        rows_payload.append(
            {
                "index": index,
                "span_id": rec.span_id,
                "parent_span_id": rec.parent_span_id,
                "phase": rec.phase.value,
                "name": rec.name,
                "kind": rec.kind,
                "category": _category(rec.name),
                "timestamp": rec.timestamp.isoformat(),
                "offset_ms": offset_ms,
                "duration_ms": dur_ms,
                "left_pct": round(min(98.0, (offset_ms / total_ms) * 100.0), 2),
                "width_pct": round(max(1.2, min(100.0, (dur_ms / total_ms) * 100.0)), 2),
                "attributes": rec.attributes,
            }
        )

    page_title = html.escape(title or f"AegisHarness Trace · {summary.session_id}")
    payload_json = json.dumps(
        {"summary": summary.model_dump(mode="json"), "events": rows_payload},
        ensure_ascii=False,
    ).replace("</", "<\\/")

    cache_pct = f"{summary.cache_hit_rate * 100:.1f}%"
    safe_session = html.escape(summary.session_id)
    safe_trace_id = html.escape(summary.trace_id)
    safe_status = html.escape(summary.status)

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{page_title}</title>
<style>
  :root {{
    --bg: #0b1020; --panel: #131a2e; --panel-2: #19223c; --border: #273356;
    --text: #e6ecff; --muted: #93a4cc; --accent: #5eead4;
    --phase: #38bdf8; --llm: #a78bfa; --tool: #2dd4bf;
    --wal: #f59e0b; --approval: #22c55e; --context: #f472b6; --security: #ef4444;
  }}
  * {{ box-sizing: border-box; }}
  body {{ margin: 0; font-family: ui-sans-serif, system-ui, -apple-system, Segoe UI, sans-serif;
    background: var(--bg); color: var(--text); line-height: 1.45; }}
  header {{ padding: 20px 28px; border-bottom: 1px solid var(--border); background: var(--panel);
    display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center; gap: 12px; }}
  h1 {{ margin: 0; font-size: 1.2rem; font-weight: 700; }}
  .sub {{ color: var(--muted); font-size: 0.84rem; margin-top: 4px; font-family: ui-monospace, monospace; }}
  .pill {{ padding: 4px 10px; border-radius: 999px; font-size: 0.78rem; font-weight: 700;
    background: rgba(56, 189, 248, 0.16); color: #7dd3fc; border: 1px solid rgba(56,189,248,.4); }}
  .pill.DONE {{ background: rgba(34, 197, 94, 0.16); color: #86efac; border-color: rgba(34,197,94,.4); }}
  .pill.HARD_REJECT, .pill.STOPPED {{ background: rgba(239, 68, 68, 0.16); color: #fca5a5; border-color: rgba(239,68,68,.4); }}
  .wrap {{ padding: 20px 28px; max-width: 1440px; margin: 0 auto; }}
  .kpis {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(175px, 1fr)); gap: 12px; margin-bottom: 18px; }}
  .card {{ background: var(--panel); border: 1px solid var(--border); border-radius: 10px; padding: 12px 14px; }}
  .card .k {{ color: var(--muted); font-size: 0.75rem; text-transform: uppercase; letter-spacing: .04em; }}
  .card .v {{ font-size: 1.25rem; font-weight: 700; margin-top: 4px; font-family: ui-monospace, monospace; }}
  .card .m {{ color: var(--muted); font-size: 0.76rem; margin-top: 2px; }}
  .toolbar {{ display: flex; flex-wrap: wrap; gap: 8px; align-items: center; margin-bottom: 14px; }}
  .btn {{ background: var(--panel); color: var(--muted); border: 1px solid var(--border);
    padding: 6px 11px; border-radius: 8px; cursor: pointer; font-size: 0.8rem; }}
  .btn.active {{ background: var(--panel-2); color: var(--accent); border-color: var(--accent); }}
  input.search {{ margin-left: auto; background: var(--panel); color: var(--text); border: 1px solid var(--border);
    border-radius: 8px; padding: 6px 10px; min-width: 240px; font-size: 0.84rem; }}
  .split {{ display: grid; grid-template-columns: 1fr 380px; gap: 14px; align-items: start; }}
  @media (max-width: 1020px) {{ .split {{ grid-template-columns: 1fr; }} }}
  .table-box {{ background: var(--panel); border: 1px solid var(--border); border-radius: 10px; overflow: hidden; }}
  table {{ width: 100%; border-collapse: collapse; font-size: 0.83rem; }}
  th {{ text-align: left; padding: 10px 12px; background: var(--panel-2); color: var(--muted);
    font-weight: 600; border-bottom: 1px solid var(--border); }}
  td {{ padding: 8px 12px; border-bottom: 1px solid rgba(39,51,86,0.6); vertical-align: middle; }}
  tr.row {{ cursor: pointer; }}
  tr.row:hover, tr.row.selected {{ background: rgba(94, 234, 212, 0.08); }}
  .mono {{ font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 0.78rem; }}
  .track {{ position: relative; height: 12px; background: rgba(255,255,255,0.05); border-radius: 6px; min-width: 180px; }}
  .bar {{ position: absolute; top: 2px; height: 8px; border-radius: 4px; }}
  .cat-phase {{ background: var(--phase); }}
  .cat-llm {{ background: var(--llm); }}
  .cat-tool {{ background: var(--tool); }}
  .cat-wal {{ background: var(--wal); }}
  .cat-approval {{ background: var(--approval); }}
  .cat-context {{ background: var(--context); }}
  .cat-security {{ background: var(--security); }}
  .drawer {{ background: var(--panel); border: 1px solid var(--border); border-radius: 10px; padding: 14px;
    position: sticky; top: 16px; }}
  .drawer h2 {{ margin: 0 0 8px; font-size: 0.95rem; }}
  pre {{ margin: 0; white-space: pre-wrap; word-break: break-word; background: #0a0f1c;
    border: 1px solid var(--border); border-radius: 8px; padding: 10px; font-size: 0.76rem;
    max-height: 520px; overflow: auto; }}
</style>
</head>
<body>
<header>
  <div>
    <h1>{page_title}</h1>
    <div class="sub">session={safe_session} · trace_id={safe_trace_id}</div>
  </div>
  <span class="pill {safe_status}">{safe_status}</span>
</header>
<div class="wrap">
  <section class="kpis">
    <div class="card"><div class="k">Duration</div><div class="v">{summary.total_duration_ms:.1f} ms</div><div class="m">{summary.event_count} events</div></div>
    <div class="card"><div class="k">Turns / Tools</div><div class="v">{summary.turns} / {summary.tool_calls}</div><div class="m">compactions={summary.compactions}</div></div>
    <div class="card"><div class="k">Tokens (In / Out)</div><div class="v">{summary.prompt_tokens} / {summary.completion_tokens}</div><div class="m">hit={summary.prompt_cache_hit_tokens} miss={summary.prompt_cache_miss_tokens}</div></div>
    <div class="card"><div class="k">KV-Cache Hit Rate</div><div class="v">{cache_pct}</div><div class="m">DeepSeek / OpenAI telemetry</div></div>
    <div class="card"><div class="k">WAL / Security</div><div class="v">{summary.wal_events} / {summary.security_audits}</div><div class="m">crash-safe receipts &amp; audits</div></div>
  </section>
  <div class="toolbar" id="toolbar">
    <input class="search" id="search" type="search" placeholder="Filter by event name or attributes...">
  </div>
  <div class="split">
    <div class="table-box">
      <table>
        <thead><tr><th>#</th><th>Phase</th><th>Event</th><th>Waterfall</th><th>+Offset</th><th>Dur</th></tr></thead>
        <tbody id="tbody"></tbody>
      </table>
    </div>
    <aside class="drawer">
      <h2 id="detail-title">Select a span/event</h2>
      <pre id="detail-json">{{}}</pre>
    </aside>
  </div>
</div>
<script id="trace-data" type="application/json">{payload_json}</script>
<script>
(() => {{
  const data = JSON.parse(document.getElementById("trace-data").textContent);
  const events = data.events || [];
  const tbody = document.getElementById("tbody");
  const toolbar = document.getElementById("toolbar");
  const search = document.getElementById("search");
  const detailTitle = document.getElementById("detail-title");
  const detailJson = document.getElementById("detail-json");
  let activePhase = "ALL";
  let selectedIdx = 0;

  const phases = ["ALL", ...new Set(events.map(e => e.phase))];
  phases.forEach(ph => {{
    const btn = document.createElement("button");
    btn.className = "btn" + (ph === "ALL" ? " active" : "");
    btn.textContent = ph;
    btn.addEventListener("click", () => {{
      activePhase = ph;
      toolbar.querySelectorAll(".btn").forEach(b => b.classList.toggle("active", b.textContent === ph));
      render();
    }});
    toolbar.insertBefore(btn, search);
  }});

  function showDetail(ev) {{
    selectedIdx = ev.index;
    detailTitle.textContent = ev.phase + " / " + ev.name;
    detailJson.textContent = JSON.stringify(ev, null, 2);
    tbody.querySelectorAll("tr.row").forEach(r => r.classList.toggle("selected", Number(r.dataset.idx) === selectedIdx));
  }}

  function render() {{
    const q = search.value.trim().toLowerCase();
    tbody.textContent = "";
    const filtered = events.filter(ev => {{
      if (activePhase !== "ALL" && ev.phase !== activePhase) return false;
      if (!q) return true;
      return ev.name.toLowerCase().includes(q) || JSON.stringify(ev.attributes).toLowerCase().includes(q);
    }});
    filtered.forEach(ev => {{
      const tr = document.createElement("tr");
      tr.className = "row" + (ev.index === selectedIdx ? " selected" : "");
      tr.dataset.idx = String(ev.index);

      const c1 = document.createElement("td"); c1.className = "mono"; c1.textContent = String(ev.index + 1);
      const c2 = document.createElement("td"); c2.className = "mono"; c2.textContent = ev.phase;
      const c3 = document.createElement("td"); c3.className = "mono"; c3.textContent = ev.name;
      const c4 = document.createElement("td");
      const track = document.createElement("div"); track.className = "track";
      const bar = document.createElement("div"); bar.className = "bar cat-" + ev.category;
      bar.style.left = ev.left_pct + "%";
      bar.style.width = ev.width_pct + "%";
      track.appendChild(bar); c4.appendChild(track);
      const c5 = document.createElement("td"); c5.className = "mono"; c5.textContent = "+" + ev.offset_ms + "ms";
      const c6 = document.createElement("td"); c6.className = "mono"; c6.textContent = ev.duration_ms > 0 ? ev.duration_ms + "ms" : "-";

      tr.append(c1, c2, c3, c4, c5, c6);
      tr.addEventListener("click", () => showDetail(ev));
      tbody.appendChild(tr);
    }});
    if (filtered.length > 0 && !filtered.some(e => e.index === selectedIdx)) {{
      showDetail(filtered[0]);
    }}
  }}

  search.addEventListener("input", render);
  render();
  if (events.length > 0) showDetail(events[0]);
}})();
</script>
</body>
</html>
"""


def export_trace_html(jsonl_path: Path, output_path: Path | None = None) -> Path:
    records = load_trace(jsonl_path)
    target = output_path or jsonl_path.with_suffix(".html")
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(render_trace_html(records), encoding="utf-8")
    return target
