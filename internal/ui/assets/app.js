(() => {
  const state = {
    selectedTrace: "",
    selectedSpanID: "",
    tailSocket: null,
    tailPaused: false,
    tailRows: [],
  };
  const reqSeq = {
    search: 0,
    trace: 0,
    diff: 0,
    topo: 0,
    logs: 0,
    metrics: 0,
    alerts: 0,
  };

  const $ = (id) => document.getElementById(id);

  function fmtDur(ns) {
    const v = Number(ns || 0);
    const av = Math.abs(v);
    if (av >= 1e9) return (v / 1e9).toFixed(2) + " s";
    if (av >= 1e6) return (v / 1e6).toFixed(2) + " ms";
    if (av >= 1e3) return (v / 1e3).toFixed(1) + " us";
    return v + " ns";
  }

  function fmtBytes(b) {
    const v = Number(b || 0);
    if (v >= 1024 ** 3) return (v / 1024 ** 3).toFixed(2) + " GiB";
    if (v >= 1024 ** 2) return (v / 1024 ** 2).toFixed(2) + " MiB";
    if (v >= 1024) return (v / 1024).toFixed(1) + " KiB";
    return v + " B";
  }

  function fmtNS(nsStr) {
    if (!nsStr) return "-";
    try {
      const ms = Number(BigInt(nsStr) / 1000000n);
      if (!Number.isFinite(ms) || ms <= 0) return String(nsStr);
      return new Date(ms).toISOString().replace("T", " ").replace("Z", "");
    } catch {
      return String(nsStr);
    }
  }

  function el(tag, className, text) {
    const node = document.createElement(tag);
    if (className) node.className = className;
    if (text !== undefined && text !== null) node.textContent = String(text);
    return node;
  }

  function clear(node) {
    while (node.firstChild) node.removeChild(node.firstChild);
  }

  function pill(text, kind) {
    return el("span", "pill " + kind, text);
  }

  function statusKind(s) {
    const v = String(s || "").toLowerCase();
    if (v === "error" || v === "fatal" || v === "firing") return "pill-err";
    if (v === "warn" || v === "pending") return "pill-warn";
    if (v === "ok" || v === "info") return "pill-ok";
    return "pill-muted";
  }

  function switchTab(name) {
    document.querySelectorAll(".tab").forEach((b) => {
      b.classList.toggle("active", b.dataset.tab === name);
    });
    document.querySelectorAll(".panel").forEach((p) => {
      p.classList.toggle("active", p.id === "tab-" + name);
    });
    if (name === "topology") loadTopology();
    if (name === "logs") loadLogs();
    if (name === "metrics") loadMetrics();
    if (name === "alerts") loadAlerts();
  }

  document.querySelectorAll(".tab").forEach((btn) => {
    btn.addEventListener("click", () => switchTab(btn.dataset.tab));
  });

  let authToken = "";
  $("auth-form").addEventListener("submit", (event) => {
    event.preventDefault();
    authToken = $("auth-token").value;
    $("auth-token").value = "";
    $("auth-form").hidden = true;
    refreshStatus();
    loadServices();
    runSearch();
  });

  async function apiJSON(url) {
    const sentToken = authToken;
    const headers = sentToken ? { Authorization: "Bearer " + sentToken } : {};
    let res;
    try {
      res = await fetch(url, { headers });
    } catch (err) {
      if (sentToken && sentToken === authToken && err instanceof TypeError) {
        $("auth-form").hidden = false;
      }
      throw err;
    }
    if (res.status === 401) {
      if (sentToken === authToken) $("auth-form").hidden = false;
      throw new Error("A valid bearer token is required");
    }
    if (res.ok && sentToken === authToken) {
      $("auth-form").hidden = true;
    }
    const body = await res.json().catch(() => ({}));
    if (!res.ok) throw new Error(body.error || ("HTTP " + res.status));
    return body;
  }

  async function refreshStatus() {
    try {
      const [hRes, st] = await Promise.all([fetch("/healthz"), apiJSON("/api/stats")]);
      const h = await hRes.json().catch(() => ({}));
      const pillEl = $("health-pill");
      pillEl.textContent = h.status || (hRes.ok ? "ok" : "degraded");
      pillEl.className = "pill " + (hRes.ok ? "pill-ok" : "pill-err");
      $("stats-summary").textContent =
        "local:" + st.local_segments + " (" + fmtBytes(st.local_bytes) + ") cold:" +
        st.cold_segments + " (" + fmtBytes(st.cold_bytes) + ")";
    } catch {
      $("health-pill").textContent = $("auth-form").hidden ? "unreachable" : "auth required";
      $("health-pill").className = "pill pill-err";
    }
  }

  async function loadServices() {
    try {
      const data = await apiJSON("/api/services");
      ["search-service", "logs-service", "metrics-service"].forEach((id) => {
        const sel = $(id);
        if (!sel) return;
        const cur = sel.value;
        clear(sel);
        sel.appendChild(el("option", "", "All services"));
        sel.firstChild.value = "";
        (data.services || []).forEach((svc) => {
          const opt = el("option", "", svc);
          opt.value = svc;
          sel.appendChild(opt);
        });
        sel.value = cur;
      });
    } catch {
    }
  }

  function timeWindowParams(secStr) {
    const secs = Number(secStr || 0);
    if (!secs) return "";
    const nowNS = BigInt(Date.now()) * 1000000n;
    const startNS = nowNS - BigInt(secs) * 1000000000n;
    return "&start=" + startNS.toString() + "&end=" + nowNS.toString();
  }

  function splitPipe(q) {
    let quote = "";
    for (let i = 0; i < q.length; i++) {
      const ch = q[i];
      if (quote) {
        if (ch === "\\" && i + 1 < q.length) i++;
        else if (ch === quote) quote = "";
      } else if (ch === '"' || ch === "'") {
        quote = ch;
      } else if (ch === "|") {
        return [q.slice(0, i).trim(), " " + q.slice(i).trim()];
      }
    }
    return [q.trim(), ""];
  }

  async function runSearch(e) {
    if (e) e.preventDefault();
    const seq = ++reqSeq.search;
    let q = $("search-query").value.trim();
    const svc = $("search-service").value;
    if (svc) {
      const [filterPart, pipePart] = splitPipe(q);
      const svcExpr = "service = " + JSON.stringify(svc);
      q = (filterPart ? svcExpr + " and (" + filterPart + ")" : svcExpr) + pipePart;
    }
    const url = "/api/search?q=" + encodeURIComponent(q) +
      "&limit=" + encodeURIComponent($("search-limit").value) +
      timeWindowParams($("search-window").value);

    $("search-status").textContent = "Querying...";
    try {
      const data = await apiJSON(url);
      if (seq !== reqSeq.search) return;
      renderSearchResults(data);
    } catch (err) {
      if (seq !== reqSeq.search) return;
      $("search-status").textContent = "Error: " + err.message;
      clear($("search-head"));
      clear($("search-body"));
    }
  }

  function renderSearchResults(data) {
    const head = $("search-head");
    const body = $("search-body");
    clear(head);
    clear(body);

    if (data.groups) {
      $("search-status").textContent = "Matched " + data.matched + " spans across " + data.groups.length + " groups";
      const hr = el("tr");
      ["Group", "Count", "Value"].forEach((t) => hr.appendChild(el("th", "", t)));
      head.appendChild(hr);
      data.groups.forEach((g) => {
        const tr = el("tr");
        tr.appendChild(el("td", "mono", g.group || "*"));
        tr.appendChild(el("td", "mono", g.count));
        tr.appendChild(el("td", "mono", typeof g.value === "number" ? Number(g.value).toFixed(2) : String(g.value)));
        body.appendChild(tr);
      });
      return;
    }

    const spans = data.spans || [];
    $("search-status").textContent = "Matched " + data.matched + " spans (showing " + spans.length + ")";
    const hr = el("tr");
    ["Trace", "Service", "Operation", "Status", "Duration", "Details"].forEach((t) => hr.appendChild(el("th", "", t)));
    head.appendChild(hr);

    spans.forEach((s) => {
      const tr = el("tr");
      const traceCell = el("td");
      const btn = el("button", "link-btn", s.trace_id.slice(0, 16) + "...");
      btn.type = "button";
      btn.title = s.trace_id;
      btn.addEventListener("click", () => openTrace(s.trace_id));
      traceCell.appendChild(btn);
      tr.appendChild(traceCell);

      tr.appendChild(el("td", "mono", s.service));
      tr.appendChild(el("td", "mono", s.name));

      const stCell = el("td");
      stCell.appendChild(pill(s.status, statusKind(s.status)));
      tr.appendChild(stCell);

      tr.appendChild(el("td", "mono", fmtDur(s.duration_ns)));
      const meta = [];
      if (s.events && s.events.length) meta.push(s.events.length + " events");
      if (s.links && s.links.length) meta.push(s.links.length + " links");
      tr.appendChild(el("td", "mono", meta.join(", ") || "-"));
      body.appendChild(tr);
    });
  }

  function flattenNodes(nodes, out = []) {
    (nodes || []).forEach((n) => {
      out.push(n);
      flattenNodes(n.children, out);
    });
    return out;
  }

  function openTrace(traceID) {
    $("trace-id-input").value = traceID;
    switchTab("trace");
    loadTrace();
  }

  async function loadTrace(e) {
    if (e) e.preventDefault();
    const id = $("trace-id-input").value.trim();
    if (!id) return;
    const seq = ++reqSeq.trace;
    state.selectedTrace = id;
    state.selectedSpanID = "";
    const withLogs = $("trace-include-logs").checked;
    $("trace-summary").textContent = "Loading trace " + id + "...";
    clear($("trace-waterfall"));
    clear($("trace-logs-body"));
    clear($("trace-evidence"));
    $("trace-evidence").hidden = true;
    $("trace-explain").disabled = true;
    $("span-inspector").hidden = true;
    document.querySelector(".trace-layout").classList.remove("with-inspector");
    $("trace-logs-wrap").hidden = true;

    try {
      const data = await apiJSON("/api/traces/" + encodeURIComponent(id) + (withLogs ? "?logs=1" : ""));
      if (seq !== reqSeq.trace) return;
      renderTrace(data);
      $("trace-explain").disabled = false;
    } catch (err) {
      if (seq !== reqSeq.trace) return;
      $("trace-summary").textContent = "Error: " + err.message;
    }
  }

  async function explainTrace() {
    const seq = reqSeq.trace;
    const box = $("trace-evidence");
    const logs = !$("trace-logs-wrap").hidden;
    $("trace-explain").disabled = true;
    box.hidden = false;
    box.textContent = "Looking for earlier requests…";
    try {
      const path = "/api/traces/" + encodeURIComponent(state.selectedTrace) + "/explain";
      const report = await apiJSON(path + (logs ? "?logs=1" : ""));
      if (seq === reqSeq.trace) renderExplanation(box, report);
    } catch (err) {
      if (seq === reqSeq.trace) box.textContent = "Could not explain trace: " + err.message;
    } finally {
      if (seq === reqSeq.trace) $("trace-explain").disabled = false;
    }
  }

  function renderExplanation(box, report) {
    clear(box);
    const rows = new Map();
    for (const row of $("trace-waterfall").children) {
      const id = row.dataset.spanId;
      if (id && id !== "0000000000000000") rows.set(id, rows.has(id) ? null : row);
    }
    const seen = new Set();
    for (const op of report.operations) {
      for (const id of op.span_ids || []) {
        if (seen.has(id)) rows.delete(id);
        seen.add(id);
      }
    }
    const logs = new Map();
    const refs = new Set((report.log_refs || []).map(r => (r.span_id || "") + "/" + r.time_ns));
    for (const row of $("trace-logs-body").children) {
      const id = row.dataset.spanId;
      if (refs.has(id + "/" + row.dataset.time) && !logs.has(id)) logs.set(id, row);
    }

    function link(text, action) {
      const button = el("button", "link-btn", text);
      button.type = "button";
      button.addEventListener("click", action);
      return button;
    }

    function finding(text, ids) {
      const line = el("div", "finding");
      line.appendChild(el("span", "mono", text));
      const matches = ids.filter(id => rows.get(id));
      if (matches.length) {
        let i = 0;
        const jump = link(matches.length === 1 ? "View span" : "View 1 of " + matches.length, () => {
          const row = rows.get(matches[i]);
          row.click();
          row.scrollIntoView({ block: "center" });
          if (matches.length > 1) {
            i = (i + 1) % matches.length;
            jump.textContent = "View " + (i + 1) + " of " + matches.length;
          }
        });
        line.appendChild(jump);
      }
      const logged = matches.find(id => logs.has(id));
      if (logged) line.appendChild(link("View log", () => {
        rows.get(logged).click();
        logs.get(logged).scrollIntoView({ block: "center" });
      }));
      box.appendChild(line);
    }

    const b = report.baseline;
    const heading = el("div", "", "This request took " + fmtDur(report.duration_ns));
    if (report.reference_id) {
      heading.append(" · ", link("Reference", () => openTrace(report.reference_id)), " took " + fmtDur(report.reference_duration_ns));
    }
    box.appendChild(heading);
    if (b) {
      const median = b.samples ? " · median " + fmtDur(b.median_ns) : "";
      box.appendChild(el("div", "note", b.samples + " earlier successful request" + (b.samples === 1 ? "" : "s") + median + " · " + b.excluded + " excluded"));
    }
    for (const warning of report.warnings || []) box.appendChild(el("div", "warning", warning));

    const changes = report.operations.filter(op => op.change);
    if (report.reference_id && !changes.length) box.appendChild(el("div", "", "No notable call count or timing changes."));
    const ops = report.reference_id ? changes : report.operations;
    for (const op of ops.slice(0, 8)) {
      const name = op.path.map(p => p.service + " / " + p.name).join(" › ");
      const calls = op.calls + (op.calls === 1 ? " call" : " calls");
      let detail = calls + " · " + fmtDur(op.total_ns) + " total";
      if (op.change === "more_calls" || op.change === "fewer_calls") {
        const delta = op.calls - (op.reference_calls || 0);
        detail = (op.reference_calls || 0) + " → " + calls + " (" + (delta > 0 ? "+" : "") + delta + ")";
      } else if (op.change === "more_errors") {
        detail = "more errors · " + calls;
      } else if (op.change) {
        detail = calls + " · " + fmtDur(op.reference_total_ns) + " → " + fmtDur(op.total_ns) + " total";
      }
      finding(name + " · " + detail, op.span_ids || []);
    }
    if (ops.length > 8) box.appendChild(el("div", "note", "Showing 8 of " + ops.length + " operations."));
    for (const ev of report.events || []) finding(ev.name + " × " + ev.count + " in this request", [ev.span_id]);

    const c = b && b.comparison;
    if (!c) return;
    box.appendChild(el("div", "note", c.slow + " slow (≥2× the median, including this request) · " + c.typical + " typical"));
    for (const d of c.differences || []) {
      finding(d.label + " · " + d.slow + "/" + c.slow + " slow vs " + d.typical + "/" + c.typical + " typical", [d.span_id]);
    }
  }

  function renderTrace(data) {
    const flat = flattenNodes(data.roots);
    $("trace-summary").textContent =
      "Trace " + data.trace_id + " • " + data.total_spans + " spans • " + fmtDur(data.duration_ns) +
      " • orphans:" + data.orphan_count + " cycles:" + data.cycle_count + " skews:" + data.skew_count;

    const wf = $("trace-waterfall");
    clear(wf);
    if (!flat.length) return;

    let minNS = null;
    let maxNS = null;
    flat.forEach((n) => {
      const s = BigInt(n.display_start_ns);
      const e = BigInt(n.display_end_ns);
      if (minNS === null || s < minNS) minNS = s;
      if (maxNS === null || e > maxNS) maxNS = e;
    });
    const totalSpan = Number(maxNS - minNS) || 1;

    flat.forEach((n) => {
      const row = el("div", "wf-row");
      row.dataset.spanId = n.span_id;
      const label = el("div", "wf-label");
      label.style.paddingLeft = Math.min(n.depth * 14, 160) + "px";
      label.appendChild(el("span", "mono", n.service + " / " + n.name));
      if (n.status === "error") label.appendChild(pill("err", "pill-err"));
      if (n.orphan) label.appendChild(pill("orphan", "pill-warn"));
      if (n.cycle_broken) label.appendChild(pill("cycle", "pill-warn"));
      if (n.clock_skew_adjusted) label.appendChild(pill("skew", "pill-muted"));

      const track = el("div", "wf-track");
      const leftPct = (Number(BigInt(n.display_start_ns) - minNS) / totalSpan) * 100;
      const widthPct = Math.max((Number(BigInt(n.display_end_ns) - BigInt(n.display_start_ns)) / totalSpan) * 100, 0.6);
      const bar = el("div", "wf-bar" + (n.status === "error" ? " err" : ""));
      bar.style.left = leftPct.toFixed(3) + "%";
      bar.style.width = Math.min(widthPct, 100 - leftPct).toFixed(3) + "%";
      track.appendChild(bar);

      (n.events || []).forEach((ev) => {
        const evPct = (Number(BigInt(ev.timestamp_ns) - minNS) / totalSpan) * 100;
        if (evPct >= 0 && evPct <= 100) {
          const dot = el("div", "wf-event-dot");
          dot.style.left = evPct.toFixed(3) + "%";
          dot.title = ev.name;
          track.appendChild(dot);
        }
      });

      const dur = el("div", "mono", fmtDur(n.duration_ns));
      row.appendChild(label);
      row.appendChild(track);
      row.appendChild(dur);

      row.addEventListener("click", () => {
        wf.querySelectorAll(".wf-row.selected").forEach((r) => r.classList.remove("selected"));
        row.classList.add("selected");
        state.selectedSpanID = n.span_id;
        inspectSpan(n);
        highlightLogs(n.span_id);
      });
      wf.appendChild(row);
    });

    if (data.logs && data.logs.length) {
      $("trace-logs-wrap").hidden = false;
      renderLogs(data.logs);
    }
  }

  function appendKV(parent, entries) {
    const grid = el("div", "kv-list");
    entries.forEach(([k, v]) => {
      grid.appendChild(el("div", "kv-key", k));
      grid.appendChild(el("div", "kv-val", v));
    });
    parent.appendChild(grid);
  }

  function inspectSpan(n) {
    const box = $("span-inspector");
    const content = $("inspector-content");
    box.hidden = false;
    document.querySelector(".trace-layout").classList.add("with-inspector");
    $("inspector-title").textContent = n.service + " / " + n.name;
    clear(content);

    appendKV(content, [
      ["span_id", n.span_id],
      ["parent_span_id", n.parent_span_id || "-"],
      ["kind", n.kind],
      ["status", n.status + (n.status_msg ? " (" + n.status_msg + ")" : "")],
      ["duration", fmtDur(n.duration_ns)],
    ]);

    const attrs = n.attributes ? Object.entries(n.attributes) : [];
    if (attrs.length) {
      const block = el("div", "sub-block");
      block.appendChild(el("div", "sub-title", "Attributes"));
      appendKV(block, attrs.map(([k, v]) => [k, String(v)]));
      content.appendChild(block);
    }

    if (n.events && n.events.length) {
      const block = el("div", "sub-block");
      block.appendChild(el("div", "sub-title", "Events (" + n.events.length + ")"));
      n.events.forEach((ev) => {
        const line = el("div", "mono", fmtNS(ev.timestamp_ns) + "  " + ev.name);
        block.appendChild(line);
        if (ev.attributes) {
          appendKV(block, Object.entries(ev.attributes).map(([k, v]) => ["  " + k, String(v)]));
        }
      });
      content.appendChild(block);
    }

    if (n.links && n.links.length) {
      const block = el("div", "sub-block");
      block.appendChild(el("div", "sub-title", "Links (" + n.links.length + ")"));
      n.links.forEach((lk) => {
        const row = el("div", "mono");
        const jump = el("button", "link-btn", lk.trace_id);
        jump.type = "button";
        jump.addEventListener("click", () => openTrace(lk.trace_id));
        row.appendChild(jump);
        row.appendChild(el("span", "", " / " + lk.span_id + (lk.trace_state ? " (" + lk.trace_state + ")" : "")));
        block.appendChild(row);
      });
      content.appendChild(block);
    }
  }

  function renderLogs(logs) {
    const body = $("trace-logs-body");
    clear(body);
    logs.forEach((l) => {
      const tr = el("tr");
      tr.dataset.spanId = l.span_id || "";
      tr.dataset.time = l.timestamp_ns !== "0" ? l.timestamp_ns : (l.observed_ns || "0");
      tr.appendChild(el("td", "mono", fmtNS(l.timestamp_ns !== "0" ? l.timestamp_ns : l.observed_ns)));
      const sevCell = el("td");
      sevCell.appendChild(pill(l.severity_text || l.severity, statusKind(l.severity)));
      tr.appendChild(sevCell);
      tr.appendChild(el("td", "mono", l.service));
      tr.appendChild(el("td", "mono", l.span_id || "-"));
      tr.appendChild(el("td", "mono", l.body));
      const attrs = l.attributes ? Object.entries(l.attributes).map(([k, v]) => k + "=" + v).join(", ") : "-";
      tr.appendChild(el("td", "mono", attrs));
      body.appendChild(tr);
    });
  }

  function highlightLogs(spanID) {
    $("trace-logs-body").querySelectorAll("tr").forEach((tr) => {
      tr.style.background = spanID && tr.dataset.spanId === spanID ? "rgba(74, 168, 255, 0.14)" : "";
    });
  }

  async function runDiff(e) {
    if (e) e.preventDefault();
    const base = $("diff-base-input").value.trim();
    const target = $("diff-target-input").value.trim();
    if (!base || !target) return;
    const seq = ++reqSeq.diff;
    $("diff-summary").textContent = "Comparing traces...";
    const body = $("diff-body");
    try {
      const d = await apiJSON("/api/diff?base=" + encodeURIComponent(base) + "&target=" + encodeURIComponent(target));
      if (seq !== reqSeq.diff) return;
      clear(body);
      const sign = d.duration_delta_ns > 0 ? "+" : "";
      $("diff-summary").textContent =
        "Base " + fmtDur(d.base_duration_ns) + " -> Target " + fmtDur(d.target_duration_ns) +
        " (" + sign + fmtDur(d.duration_delta_ns) + ") • regressions:" + d.regressions +
        " added:" + d.added_count + " removed:" + d.removed_count;
      flattenNodes(d.roots).forEach((n) => {
        const tr = el("tr");
        const label = el("td", "mono", n.service + " / " + n.name);
        label.style.paddingLeft = (10 + Math.min(n.depth * 14, 140)) + "px";
        tr.appendChild(label);
        tr.appendChild(el("td", "mono", n.base_count + " -> " + n.target_count));
        tr.appendChild(el("td", "mono", fmtDur(n.base_avg_ns) + " -> " + fmtDur(n.target_avg_ns)));
        const deltaNS = n.total_delta_ns;
        tr.appendChild(el("td", "mono", (deltaNS > 0 ? "+" : "") + fmtDur(deltaNS)));
        tr.appendChild(el("td", "mono", n.base_errors + " -> " + n.target_errors));
        body.appendChild(tr);
      });
    } catch (err) {
      if (seq !== reqSeq.diff) return;
      clear(body);
      $("diff-summary").textContent = "Error: " + err.message;
    }
  }

  async function loadTopology() {
    const seq = ++reqSeq.topo;
    const win = $("topo-window").value;
    $("topo-status").textContent = "Loading topology...";
    const canvas = $("topo-canvas");
    const tbody = $("topo-edges-body");
    try {
      const g = await apiJSON("/api/topology" + (win !== "0" ? "?" + timeWindowParams(win).slice(1) : ""));
      if (seq !== reqSeq.topo) return;
      clear(canvas);
      clear(tbody);
      const nodes = g.nodes || [];
      const edges = g.edges || [];
      $("topo-status").textContent = nodes.length + " services, " + edges.length + " edges";
      renderTopologySVG(canvas, nodes, edges);
      edges.forEach((edge) => {
        const tr = el("tr");
        tr.appendChild(el("td", "mono", edge.source));
        tr.appendChild(el("td", "mono", edge.target));
        tr.appendChild(el("td", "mono", edge.count));
        tr.appendChild(el("td", "mono", edge.errors));
        tr.appendChild(el("td", "mono", (edge.error_rate * 100).toFixed(1) + "%"));
        tr.appendChild(el("td", "mono", fmtDur(edge.p50_ns)));
        tr.appendChild(el("td", "mono", fmtDur(edge.p95_ns)));
        tr.appendChild(el("td", "mono", fmtDur(edge.p99_ns)));
        tbody.appendChild(tr);
      });
    } catch (err) {
      if (seq !== reqSeq.topo) return;
      clear(canvas);
      clear(tbody);
      $("topo-status").textContent = "Error: " + err.message;
    }
  }

  function renderTopologySVG(container, nodes, edges) {
    if (!nodes.length) {
      container.appendChild(el("div", "status-line", "No service traffic in window"));
      return;
    }
    const ns = "http://www.w3.org/2000/svg";
    const w = 780;
    const h = 300;
    const cx = w / 2;
    const cy = h / 2;
    const maxNodeW = Math.max(...nodes.map((n) => Math.max(88, n.service.length * 8 + 24)));
    const rx = Math.max(0, Math.min(280, nodes.length * 42, w / 2 - maxNodeW / 2 - 16));
    const ry = Math.min(105, nodes.length * 24);
    const pos = new Map();
    nodes.forEach((n, idx) => {
      const ang = (idx / nodes.length) * Math.PI * 2 - Math.PI / 2;
      pos.set(n.service, {
        x: cx + (nodes.length === 1 ? 0 : Math.cos(ang) * rx),
        y: cy + (nodes.length === 1 ? 0 : Math.sin(ang) * ry),
        w: Math.max(88, n.service.length * 8 + 24),
        h: 32,
      });
    });

    const svg = document.createElementNS(ns, "svg");
    svg.setAttribute("viewBox", "0 0 " + w + " " + h);
    svg.setAttribute("width", "100%");
    svg.setAttribute("height", String(h));

    const defs = document.createElementNS(ns, "defs");
    const marker = document.createElementNS(ns, "marker");
    marker.setAttribute("id", "arrow");
    marker.setAttribute("viewBox", "0 0 10 10");
    marker.setAttribute("refX", "9");
    marker.setAttribute("refY", "5");
    marker.setAttribute("markerWidth", "6");
    marker.setAttribute("markerHeight", "6");
    marker.setAttribute("orient", "auto-start-reverse");
    const path = document.createElementNS(ns, "path");
    path.setAttribute("d", "M 0 1 L 10 5 L 0 9 z");
    path.setAttribute("fill", "#8b9bb4");
    marker.appendChild(path);
    defs.appendChild(marker);
    svg.appendChild(defs);

    const edgeKeys = new Set(edges.map((e) => e.source + "\0" + e.target));
    edges.forEach((edge) => {
      const a = pos.get(edge.source);
      const b = pos.get(edge.target);
      if (!a || !b) return;
      const stroke = edge.errors > 0 ? "#ff5c6c" : "#4a5c7a";
      if (edge.source === edge.target) {
        const loop = document.createElementNS(ns, "path");
        const top = a.y - a.h / 2;
        loop.setAttribute("d", `M ${a.x - 14} ${top} C ${a.x - 20} ${top - 28}, ${a.x + 20} ${top - 28}, ${a.x + 14} ${top - 2}`);
        loop.setAttribute("fill", "none");
        loop.setAttribute("stroke", stroke);
        loop.setAttribute("stroke-width", "1.6");
        loop.setAttribute("marker-end", "url(#arrow)");
        svg.appendChild(loop);
        return;
      }
      const dx = b.x - a.x;
      const dy = b.y - a.y;
      const len = Math.hypot(dx, dy) || 1;
      const ux = dx / len;
      const uy = dy / len;
      const hasReverse = edgeKeys.has(edge.target + "\0" + edge.source);
      const shift = hasReverse ? 6 : 0;
      const px = -uy * shift;
      const py = ux * shift;
      const clipDist = (node, vx, vy) => {
        const hw = node.w / 2 + 4;
        const hh = node.h / 2 + 4;
        const tx = Math.abs(vx) > 1e-6 ? hw / Math.abs(vx) : Infinity;
        const ty = Math.abs(vy) > 1e-6 ? hh / Math.abs(vy) : Infinity;
        return Math.min(tx, ty);
      };
      const dStart = clipDist(a, ux, uy);
      const dEnd = clipDist(b, ux, uy);
      const line = document.createElementNS(ns, "line");
      line.setAttribute("x1", (a.x + px + ux * dStart).toFixed(1));
      line.setAttribute("y1", (a.y + py + uy * dStart).toFixed(1));
      line.setAttribute("x2", (b.x + px - ux * dEnd).toFixed(1));
      line.setAttribute("y2", (b.y + py - uy * dEnd).toFixed(1));
      line.setAttribute("stroke", stroke);
      line.setAttribute("stroke-width", "1.6");
      line.setAttribute("marker-end", "url(#arrow)");
      svg.appendChild(line);
    });

    nodes.forEach((n) => {
      const p = pos.get(n.service);
      const g = document.createElementNS(ns, "g");
      const rect = document.createElementNS(ns, "rect");
      rect.setAttribute("x", p.x - p.w / 2);
      rect.setAttribute("y", p.y - p.h / 2);
      rect.setAttribute("width", p.w);
      rect.setAttribute("height", p.h);
      rect.setAttribute("rx", "6");
      rect.setAttribute("fill", "#19202c");
      rect.setAttribute("stroke", "#4aa8ff");
      const text = document.createElementNS(ns, "text");
      text.setAttribute("x", p.x);
      text.setAttribute("y", p.y + 4);
      text.setAttribute("text-anchor", "middle");
      text.setAttribute("fill", "#e6ecf5");
      text.setAttribute("font-family", "ui-monospace, monospace");
      text.setAttribute("font-size", "12");
      text.textContent = n.service;
      g.appendChild(rect);
      g.appendChild(text);
      svg.appendChild(g);
    });
    container.appendChild(svg);
  }

  function toggleTail(e) {
    if (e) e.preventDefault();
    if (state.tailSocket) {
      state.tailSocket.close();
      return;
    }
    const proto = location.protocol === "https:" ? "wss:" : "ws:";
    const q = $("tail-query").value.trim();
    const url = proto + "//" + location.host + "/ws/tail" + (q ? "?q=" + encodeURIComponent(q) : "");
    const ws = new WebSocket(url);
    let tailFailed = false;
    state.tailSocket = ws;
    $("tail-connect").textContent = "Disconnect";
    $("tail-status").textContent = "Connecting...";

    ws.onopen = () => {
      if (state.tailSocket !== ws) return;
      $("tail-status").textContent = "Streaming live spans";
    };
    ws.onclose = () => {
      if (state.tailSocket !== ws) return;
      state.tailSocket = null;
      $("tail-connect").textContent = "Connect";
      if (!tailFailed) $("tail-status").textContent = "Disconnected";
    };
    ws.onerror = () => {
      if (state.tailSocket !== ws) return;
      tailFailed = true;
      $("tail-status").textContent = authToken || !$("auth-form").hidden
        ? "Use sabi tail with SABI_AUTH_TOKEN for authenticated live spans"
        : "WebSocket error";
    };
    ws.onmessage = (evt) => {
      if (state.tailSocket !== ws || state.tailPaused) return;
      try {
        const s = JSON.parse(evt.data);
        state.tailRows.unshift(s);
        if (state.tailRows.length > 200) state.tailRows.length = 200;
        prependTailRow(s);
      } catch {
      }
    };
  }

  function buildTailRow(s) {
    const tr = el("tr");
    const tc = el("td");
    const btn = el("button", "link-btn", s.trace_id.slice(0, 16) + "...");
    btn.type = "button";
    btn.addEventListener("click", () => openTrace(s.trace_id));
    tc.appendChild(btn);
    tr.appendChild(tc);
    tr.appendChild(el("td", "mono", s.service));
    tr.appendChild(el("td", "mono", s.name));
    const sc = el("td");
    sc.appendChild(pill(s.status, statusKind(s.status)));
    tr.appendChild(sc);
    tr.appendChild(el("td", "mono", fmtDur(s.duration_ns)));
    tr.appendChild(el("td", "mono", s.events ? s.events.length : 0));
    return tr;
  }

  function prependTailRow(s) {
    const body = $("tail-body");
    body.insertBefore(buildTailRow(s), body.firstChild);
    while (body.children.length > 200) {
      body.removeChild(body.lastChild);
    }
  }

  function renderTailRows() {
    const body = $("tail-body");
    clear(body);
    state.tailRows.forEach((s) => body.appendChild(buildTailRow(s)));
  }

  function fmtAttrs(attrs) {
    return attrs ? Object.entries(attrs).map(([k, v]) => k + "=" + v).join(" ") : "-";
  }

  function fmtNum(v) {
    return typeof v === "number" ? Number(v).toFixed(2).replace(/\.00$/, "") : String(v ?? "-");
  }

  async function loadLogs(e) {
    if (e) e.preventDefault();
    const seq = ++reqSeq.logs;
    const params = ["limit=" + encodeURIComponent($("logs-limit").value)];
    const bodyQ = $("logs-query").value.trim();
    const svc = $("logs-service").value;
    const sev = $("logs-severity").value;
    if (bodyQ) params.push("q=" + encodeURIComponent(bodyQ));
    if (svc) params.push("service=" + encodeURIComponent(svc));
    if (sev) params.push("severity=" + encodeURIComponent(sev));
    const url = "/api/logs?" + params.join("&") + timeWindowParams($("logs-window").value);

    $("logs-status").textContent = "Querying logs...";
    const body = $("logs-body");
    try {
      const data = await apiJSON(url);
      if (seq !== reqSeq.logs) return;
      clear(body);
      const rows = data.logs || [];
      $("logs-status").textContent = "Matched " + (data.matched || 0) + " logs • showing " + rows.length;
      rows.forEach((l) => {
        const tr = el("tr");
        tr.appendChild(el("td", "mono", fmtNS(l.timestamp_ns && l.timestamp_ns !== "0" ? l.timestamp_ns : l.observed_ns)));
        const sc = el("td");
        sc.appendChild(pill(l.severity_text || l.severity, statusKind(l.severity)));
        tr.appendChild(sc);
        tr.appendChild(el("td", "mono", l.service));
        const tc = el("td");
        if (l.trace_id) {
          const btn = el("button", "link-btn mono", l.trace_id.slice(0, 12) + "...");
          btn.type = "button";
          btn.title = l.trace_id;
          btn.addEventListener("click", () => openTrace(l.trace_id));
          tc.appendChild(btn);
        } else {
          tc.textContent = "-";
        }
        tr.appendChild(tc);
        tr.appendChild(el("td", "", l.body));
        tr.appendChild(el("td", "mono", fmtAttrs(l.attributes)));
        body.appendChild(tr);
      });
    } catch (err) {
      if (seq !== reqSeq.logs) return;
      clear(body);
      $("logs-status").textContent = "Error: " + err.message;
    }
  }

  async function loadMetrics(e) {
    if (e) e.preventDefault();
    const seq = ++reqSeq.metrics;
    const params = ["limit=" + encodeURIComponent($("metrics-limit").value)];
    const nameQ = $("metrics-name").value.trim();
    const svc = $("metrics-service").value;
    if (nameQ) params.push("name=" + encodeURIComponent(nameQ));
    if (svc) params.push("service=" + encodeURIComponent(svc));
    const url = "/api/metrics?" + params.join("&") + timeWindowParams($("metrics-window").value);

    $("metrics-status").textContent = "Querying metrics...";
    const body = $("metrics-body");
    try {
      const data = await apiJSON(url);
      if (seq !== reqSeq.metrics) return;
      clear(body);
      const rows = data.metrics || [];
      $("metrics-status").textContent = "Matched " + (data.matched || 0) + " points • showing " + rows.length;
      rows.forEach((m) => {
        const tr = el("tr");
        tr.appendChild(el("td", "mono", fmtNS(m.timestamp_ns)));
        tr.appendChild(el("td", "mono", m.name));
        tr.appendChild(el("td", "mono", m.service));
        const tc = el("td");
        tc.appendChild(pill(m.type, "pill-muted"));
        tr.appendChild(tc);
        tr.appendChild(el("td", "mono", fmtNum(m.value)));
        tr.appendChild(el("td", "mono", fmtAttrs(m.attributes)));
        body.appendChild(tr);
      });
    } catch (err) {
      if (seq !== reqSeq.metrics) return;
      clear(body);
      $("metrics-status").textContent = "Error: " + err.message;
    }
  }

  async function loadAlerts() {
    const seq = ++reqSeq.alerts;
    $("alerts-status").textContent = "Loading alert rules...";
    const body = $("alerts-body");
    try {
      const data = await apiJSON("/api/alerts");
      if (seq !== reqSeq.alerts) return;
      clear(body);
      const rules = data.rules || [];
      const firing = rules.filter((r) => r.state === "firing").length;
      const pending = rules.filter((r) => r.state === "pending").length;
      $("alerts-status").textContent = rules.length + " rules • firing:" + firing + " pending:" + pending;
      rules.forEach((r) => {
        const tr = el("tr");
        tr.appendChild(el("td", "mono", r.name));
        const st = el("td");
        st.appendChild(pill(r.state, statusKind(r.state)));
        tr.appendChild(st);
        const valText = fmtNum(r.last_value);
        tr.appendChild(el("td", "mono", valText + (r.matching_group ? " (" + r.matching_group + ")" : "")));
        tr.appendChild(el("td", "mono", r.fires || 0));
        tr.appendChild(el("td", "mono", r.last_evaluated ? r.last_evaluated.replace("T", " ").replace("Z", "") : "-"));
        const qCell = el("td");
        const qBtn = el("button", "link-btn", r.query);
        qBtn.type = "button";
        qBtn.addEventListener("click", () => {
          $("search-service").value = "";
          $("search-query").value = r.query;
          switchTab("search");
          runSearch();
        });
        qCell.appendChild(qBtn);
        tr.appendChild(qCell);
        const notes = [];
        if (r.labels) {
          notes.push(Object.entries(r.labels).map(([k, v]) => k + "=" + v).join(", "));
        }
        if (r.last_error) notes.push("eval_err: " + r.last_error);
        if (r.last_webhook_error) notes.push("webhook_err: " + r.last_webhook_error);
        tr.appendChild(el("td", "mono", notes.join(" | ") || "-"));
        body.appendChild(tr);
      });
    } catch (err) {
      if (seq !== reqSeq.alerts) return;
      clear(body);
      $("alerts-status").textContent = "Error: " + err.message;
    }
  }

  $("search-form").addEventListener("submit", runSearch);
  $("trace-form").addEventListener("submit", loadTrace);
  $("trace-explain").addEventListener("click", explainTrace);
  $("diff-form").addEventListener("submit", runDiff);
  $("topo-refresh").addEventListener("click", loadTopology);
  $("logs-form").addEventListener("submit", loadLogs);
  $("metrics-form").addEventListener("submit", loadMetrics);
  $("alerts-refresh").addEventListener("click", loadAlerts);
  $("tail-form").addEventListener("submit", toggleTail);
  $("tail-pause").addEventListener("click", () => {
    state.tailPaused = !state.tailPaused;
    $("tail-pause").textContent = state.tailPaused ? "Resume" : "Pause";
  });
  $("tail-clear").addEventListener("click", () => {
    state.tailRows = [];
    renderTailRows();
  });

  document.querySelectorAll(".chip").forEach((chip) => {
    chip.addEventListener("click", () => {
      $("search-query").value = chip.dataset.query;
      runSearch();
    });
  });

  refreshStatus();
  loadServices();
  runSearch();
  setInterval(refreshStatus, 10000);
})();
