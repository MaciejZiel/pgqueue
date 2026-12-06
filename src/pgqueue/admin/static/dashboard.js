"use strict";

(() => {
  const POLL_MS = 2000;
  const STALE_MS = 3500; // no snapshot for this long: the page is not live, find out why
  const PROBLEMS_EVERY = 4; // refresh the problems table every Nth snapshot
  const FEED_ITEMS = 12;
  const FRESH_MAX = 3; // highlight at most this many new feed rows per update
  const READ_ONLY = document.body.dataset.readOnly === "true";
  const ACTION_HEADERS = { "X-PgQueue-Action": "1" };
  const state = {
    paused: false,
    problemStatus: "retrying",
    source: null,
    pollTimer: null,
    last: null,
    ticks: 0,
    problemCount: null,
    problemsAt: -PROBLEMS_EVERY, // tick of the last problems refresh; the first snapshot loads it
    problemsRequest: 0, // only the latest problems response is drawn
    levels: new Map(), // meter key -> level shown last, so a re-rendered bar moves from there
    seenFeed: new Set(),
    firstFeed: true,
    drawerJob: null,
    drawerReturn: null,
    lastAt: null,
    since: Date.now(), // when the current connection attempt started
    checking: false,
  };
  const $ = (id) => document.getElementById(id);
  const fmt = new Intl.NumberFormat();
  const NS = "http://www.w3.org/2000/svg";


  function el(tag, attrs = {}, ...children) {
    const node = document.createElement(tag);
    for (const [key, value] of Object.entries(attrs)) {
      if (key === "class") node.className = value;
      else if (key === "style") Object.assign(node.style, value); // CSSOM, not a style attribute (CSP)
      else if (key.startsWith("on")) node.addEventListener(key.slice(2), value);
      else if (value !== null && value !== undefined) node.setAttribute(key, value);
    }
    for (const child of children.flat()) {
      if (child === null || child === undefined) continue;
      node.append(child instanceof Node ? child : document.createTextNode(String(child)));
    }
    return node;
  }

  function svg(tag, attrs = {}, text) {
    const node = document.createElementNS(NS, tag);
    for (const [key, value] of Object.entries(attrs)) node.setAttribute(key, value);
    if (text !== undefined) node.textContent = text;
    return node;
  }

  const num = (value, cls = "") => el("td", { class: `num ${value === 0 ? "zero" : cls}` }, fmt.format(value));

  function ago(iso, now) {
    const seconds = Math.max(0, (now - new Date(iso)) / 1000);
    if (seconds < 1.5) return "just now";
    if (seconds < 60) return `${Math.round(seconds)}s ago`;
    if (seconds < 3600) return `${Math.round(seconds / 60)}m ago`;
    if (seconds < 86400) return `${Math.round(seconds / 3600)}h ago`;
    return `${Math.round(seconds / 86400)}d ago`;
  }

  function until(iso, now) {
    const seconds = (new Date(iso) - now) / 1000;
    if (seconds < 0.5) return "due now";
    if (seconds < 60) return `in ${Math.round(seconds)}s`;
    if (seconds < 3600) return `in ${Math.round(seconds / 60)}m`;
    return `in ${Math.round(seconds / 3600)}h`;
  }

  function seconds(value) {
    if (value === null || value === undefined) return "–";
    if (value === 0) return "0 s";
    if (value < 0.0095) return `${(value * 1000).toFixed(1)} ms`;
    if (value < 0.995) return `${Math.round(value * 1000)} ms`;
    if (value < 60) return `${value.toFixed(value < 10 ? 2 : 1)} s`;
    if (value < 3600) return `${(value / 60).toFixed(1)} min`;
    return `${(value / 3600).toFixed(1)} h`;
  }

  const pair = (stats) => (stats.samples ? `${seconds(stats.p50)} / ${seconds(stats.p95)}` : "–");

  function lastLine(error) {
    if (!error) return "";
    const lines = error.trim().split("\n");
    return lines[lines.length - 1];
  }

  function shortId(id) {
    // hostname:pid:random -> pid:random keeps rows readable
    const parts = id.split(":");
    return parts.length >= 3 ? parts.slice(-2).join(":") : id;
  }

  // Live tables are rebuilt every second. Keep keyboard focus on the same control
  // (matched by data-focus-key) instead of dropping it to <body>.
  function keepFocus(container, rebuild) {
    const key = container.contains(document.activeElement) ? document.activeElement.dataset.focusKey : null;
    rebuild();
    if (key) container.querySelector(`[data-focus-key="${CSS.escape(key)}"]`)?.focus();
  }

  function replaceRows(tbody, rows, colspan, emptyText) {
    keepFocus(tbody, () => tbody.replaceChildren(
      ...(rows.length ? rows : [el("tr", {}, el("td", { colspan, class: "empty" }, ...[emptyText].flat()))]),
    ));
  }

  const jobLink = (id) => el("button", { type: "button", class: "link", "data-focus-key": `job-${id}`, onclick: (event) => openJob(id, event.currentTarget) }, `#${id}`);

  // A meter is rebuilt with each snapshot. Its fill is created at the level shown last and
  // moved to the new one by settleMeters(), after the browser has seen the old level.
  const pendingMeters = [];

  function meter(key, level, label, fillClass = "") {
    const target = Math.max(0, Math.min(1, level));
    const fill = el("div", { class: `fill ${fillClass}` });
    fill.style.setProperty("--level", String(state.levels.get(key) ?? target));
    state.levels.set(key, target);
    pendingMeters.push([key, fill, target]);
    return el("div", { class: "meter" }, el("div", { class: "track" }, fill), el("span", { class: "label" }, label));
  }

  function settleMeters() {
    const shown = new Set(pendingMeters.map(([key]) => key));
    for (const key of state.levels.keys()) if (!shown.has(key)) state.levels.delete(key);
    if (!pendingMeters.length) return;
    void document.body.offsetHeight; // commit the starting levels so the change transitions
    for (const [, fill, target] of pendingMeters.splice(0)) fill.style.setProperty("--level", String(target));
  }

  function toast(message) {
    const node = $("toast");
    node.textContent = message;
    node.hidden = false;
    clearTimeout(toast.timer);
    toast.timer = setTimeout(() => { node.hidden = true; }, 2600);
  }

  async function api(path, options = {}) {
    const response = await fetch(path, { credentials: "same-origin", ...options });
    if (!response.ok) {
      let detail = response.statusText;
      try { detail = (await response.json()).detail || detail; } catch { /* not JSON */ }
      throw new Error(`${response.status}: ${detail}`);
    }
    return response.json();
  }


  function setText(id, text, cls) {
    const node = $(id);
    if (node.textContent !== text) node.textContent = text;
    if (cls !== undefined) node.classList.toggle(cls[0], cls[1]);
  }

  function renderKpis(data) {
    const t = data.totals;
    const s = data.stats;
    const stopped = t.dead + t.failed;
    const alive = data.workers.filter((w) => w.alive).length;
    const lost = data.workers.length - alive;
    // Colour only numbers that need attention; a zero is not a warning.
    setText("kpi-waiting", fmt.format(t.queued + t.retrying));
    setText("kpi-wait", data.queues.length ? seconds(Math.max(...data.queues.map((q) => q.lag_seconds))) : "–");
    setText("kpi-stopped", fmt.format(stopped), ["failed", stopped > 0]);
    setText("kpi-workers", fmt.format(alive), ["failed", data.workers.length > 0 && alive === 0]);
    setText("kpi-workers-unit", lost ? `alive, ${lost} lost` : "alive", ["failed", lost > 0]);
    setText("stat-rate", s.jobs_per_second.toFixed(1));
    setText("stat-pickup", pair(s.pickup));
    setText("stat-run", pair(s.run));
    setText("stat-retries", fmt.format(s.retries));
  }


  // Four gridline steps of 1, 2, 2.5 or 5 x 10^n (at least 1), so tick labels stay round.
  function niceMax(value) {
    const raw = Math.max(1, value / 4);
    const magnitude = 10 ** Math.floor(Math.log10(raw));
    for (const step of [1, 2, 2.5, 5, 10]) {
      if (raw <= step * magnitude) return 4 * step * magnitude;
    }
    return 40 * magnitude;
  }

  function renderChart(points) {
    const host = $("chart");
    const width = Math.max(host.clientWidth, 280);
    const height = host.clientHeight || 180;
    const pad = { top: 8, right: 4, bottom: 22, left: 36 };
    const plotW = width - pad.left - pad.right;
    const plotH = height - pad.top - pad.bottom;
    const max = niceMax(Math.max(...points.map((p) => p.succeeded + p.failed)));
    const slot = plotW / points.length;
    const barW = Math.max(1, slot * 0.78);
    const y = (v) => pad.top + plotH - (v / max) * plotH;
    const root = svg("svg", { viewBox: `0 0 ${width} ${height}` });

    for (let i = 0; i <= 4; i++) {
      const value = (max / 4) * i;
      root.append(svg("line", { class: "gridline", x1: pad.left, x2: width - pad.right, y1: y(value), y2: y(value) }));
      root.append(svg("text", { class: "axis", x: pad.left - 6, y: y(value) + 4, "text-anchor": "end" }, fmt.format(Math.round(value * 10) / 10)));
    }
    points.forEach((p, i) => {
      const x = pad.left + i * slot + (slot - barW) / 2;
      const okTop = y(p.succeeded);
      if (p.succeeded) root.append(svg("rect", { class: "bar-ok", x, y: okTop, width: barW, height: pad.top + plotH - okTop }));
      if (p.failed) {
        const failTop = y(p.succeeded + p.failed);
        root.append(svg("rect", { class: "bar-fail", x, y: failTop, width: barW, height: okTop - failTop }));
      }
      const behind = points.length - 1 - i;
      if (behind % 30 === 0) {
        root.append(svg("text", { class: "axis", x: x + barW / 2, y: height - 6, "text-anchor": i === 0 ? "start" : behind === 0 ? "end" : "middle" }, behind === 0 ? "now" : `-${behind}s`));
      }
      const hit = svg("rect", { class: "hit", x: pad.left + i * slot, y: pad.top, width: slot, height: plotH });
      hit.addEventListener("mouseenter", () => showTip(host, pad.left + i * slot + slot / 2, okTop, p, behind));
      hit.addEventListener("mouseleave", () => hideTip(host));
      root.append(hit);
    });
    host.replaceChildren(root);
    const total = points.reduce((n, p) => n + p.succeeded + p.failed, 0);
    host.setAttribute("aria-label", `Throughput over the last two minutes: ${total} jobs finished, peak ${Math.max(...points.map((p) => p.succeeded + p.failed))} per second`);
  }

  function showTip(host, x, top, point, behind) {
    hideTip(host);
    const tip = el("div", { class: "tooltip" }, `${behind === 0 ? "now" : `${behind}s ago`}: ${point.succeeded} succeeded, ${point.failed} failed`);
    tip.style.left = `${(x / host.clientWidth) * 100}%`;
    tip.style.top = `${Math.max(top, 40)}px`;
    host.append(tip);
  }

  function hideTip(host) {
    host.querySelectorAll(".tooltip").forEach((n) => n.remove());
  }


  // One sample per second over the throughput window, computed by the server.
  function sparkline(samples, length) {
    const w = 200;
    const h = 24;
    const values = samples.length ? samples : new Array(length).fill(0);
    const max = Math.max(5, ...values);
    const step = w / Math.max(1, values.length - 1);
    const pts = values.map((v, i) => [i * step, h - 2 - (v / max) * (h - 4)]);
    const line = pts.map(([px, py], i) => `${i ? "L" : "M"}${px.toFixed(1)} ${py.toFixed(1)}`).join(" ");
    const area = `${line} L${w} ${h} L0 ${h} Z`;
    const root = svg("svg", { class: "spark", viewBox: `0 0 ${w} ${h}`, preserveAspectRatio: "none", "aria-hidden": "true" });
    root.append(svg("line", { class: "base", x1: 0, x2: w, y1: h - 1, y2: h - 1 }), svg("path", { class: "area", d: area }), svg("path", { class: "line", d: line }));
    return root;
  }

  function renderQueues(data) {
    const rows = data.queues.map((q) => {
      const waiting = q.counts.queued + q.counts.retrying;
      return el("tr", {},
        el("td", { class: "queue" }, q.queue),
        num(waiting),
        num(q.counts.running),
        num(q.counts.retrying, "retrying"),
        num(q.counts.dead + q.counts.failed, "failed"),
        el("td", { class: "num" }, seconds(q.lag_seconds)),
        el("td", { class: "spark-col" }, sparkline(data.backlog[q.queue] || [], data.stats.window_seconds)));
    });
    replaceRows($("queues"), rows, 7, ["No jobs yet. Jobs show up here once something calls ", el("code", {}, "enqueue()"), "."]);
  }


  function renderWorkers(data) {
    const now = new Date(data.now);
    const rows = data.workers.map((w) => {
      const age = (now - new Date(w.last_seen_at)) / 1000;
      return el("tr", { class: w.alive ? "" : "lost" },
        el("td", {},
          el("span", { class: "worker-id", title: w.hostname ? `${w.id} · ${w.hostname} pid ${w.pid}` : w.id }, shortId(w.id)),
          el("span", { class: "worker-queues" }, `${w.queues.join(", ")} · lease ${w.lease_seconds}s`)),
        el("td", { class: `num ${w.alive ? "" : "stale"}` }, age < 1.5 ? "just now" : `${age.toFixed(0)}s ago`),
        el("td", {}, meter(`slots-${w.id}`, w.in_flight / w.concurrency, `${w.in_flight} of ${w.concurrency}`)),
        num(w.processed),
        num(w.failed, "failed"));
    });
    replaceRows($("workers"), rows, 5, ["No worker has checked in. Start one with ", el("code", {}, "pgqueue worker yourapp.jobs:app"), "."]);
  }

  function renderLeases(data) {
    const now = new Date(data.now);
    const workerLease = new Map(data.workers.map((w) => [w.id, w.lease_seconds]));
    const rows = data.running.map((job) => {
      const left = (new Date(job.locked_until) - now) / 1000;
      const total = workerLease.get(job.locked_by) || 30;
      const level = left / total;
      return el("tr", {},
        el("td", { class: "num" }, jobLink(job.id)),
        el("td", { class: "mono" }, job.task),
        el("td", { class: "queue" }, job.queue),
        el("td", { class: "mono" }, shortId(job.locked_by)),
        el("td", { class: "num" }, `${job.attempts} of ${job.max_attempts}`),
        // The snapshot's clock is read before the query, so a job claimed meanwhile looks a few ms in the future.
        el("td", { class: "num" }, seconds(Math.max(0, (now - new Date(job.started_at)) / 1000))),
        el("td", {}, meter(`lease-${job.id}-${job.attempts}`, level, left > 0 ? `${left.toFixed(0)} s` : "expired", `lease ${level < 0.35 ? "low" : ""}`)));
    });
    replaceRows($("leases"), rows, 7, "Nothing is running right now.");
  }


  function renderFeed(data) {
    const now = new Date(data.now);
    const feed = data.feed.slice(0, FEED_ITEMS);
    const keys = feed.map((item) => `${item.id}:${item.status}:${item.attempts}`);
    const unseen = keys.filter((key) => !state.seenFeed.has(key)).length;
    const highlight = !state.firstFeed && unseen <= FRESH_MAX;
    const items = feed.map((item, i) => {
      const fresh = highlight && !state.seenFeed.has(keys[i]);
      state.seenFeed.add(keys[i]);
      const detail = item.status === "succeeded" && item.duration !== null
        ? `${seconds(item.duration)}`
        : `attempt ${item.attempts} of ${item.max_attempts}`;
      // A succeeded job can still carry the error of an earlier attempt: show it, but not as a failure.
      const earlier = item.status === "succeeded" || item.status === "running";
      return el("li", { class: fresh ? "fresh" : "" },
        el("span", { class: `pill ${item.status}` }, item.status),
        el("span", { class: "what" },
          el("span", { class: "task" }, `#${item.id} ${item.task}`), " ",
          el("span", { class: "detail" }, el("span", { class: "queue" }, item.queue), ` · ${detail}`),
          item.error ? el("span", { class: `err ${earlier ? "earlier" : ""}`, title: item.error }, earlier ? `earlier attempt: ${item.error}` : item.error) : null),
        el("span", { class: "when" }, ago(item.at, now)));
    });
    state.firstFeed = false;
    if (state.seenFeed.size > 2000) state.seenFeed = new Set([...state.seenFeed].slice(-500));
    $("feed").replaceChildren(...(items.length ? items : [el("li", { class: "empty" }, "Jobs appear here as workers start and finish them.")]));
  }

  function renderPeriodic(data) {
    const now = new Date(data.now);
    const rows = data.periodic.map((p) =>
      el("tr", {},
        el("td", { class: "mono" }, p.name),
        el("td", { class: "mono" }, p.cron),
        el("td", { class: "mono" }, p.task),
        el("td", { class: "queue" }, p.queue),
        el("td", { class: "num" }, until(p.next_run_at, now)),
        el("td", { class: "num" }, p.last_run_at ? ago(p.last_run_at, now) : "never"),
      ));
    replaceRows($("periodic"), rows, 6, ["No schedules. Add one with ", el("code", {}, '@app.periodic("*/5 * * * *")'), " on a task."]);
  }

  function renderTabs(data) {
    document.querySelectorAll(".tabs button").forEach((button) => {
      const count = data.totals[button.dataset.status] || 0;
      let badge = button.querySelector(".count");
      if (!badge) { badge = el("span", { class: "count" }); button.append(badge); }
      badge.textContent = fmt.format(count);
    });
    if (READ_ONLY) return;
    const status = state.problemStatus;
    const buttons = data.queues
      .filter((q) => q.counts[status] > 0)
      .map((q) => el("button", { type: "button", "data-focus-key": `bulk-${q.queue}`, onclick: (e) => requeueQueue(e.currentTarget, q.queue, status) },
        `Requeue all ${status} in `, el("span", { class: "mono" }, q.queue), ` (${fmt.format(q.counts[status])})`));
    keepFocus($("bulk"), () => $("bulk").replaceChildren(...buttons));
  }

  async function renderProblems(now) {
    const request = ++state.problemsRequest;
    const panel = $("problems-panel");
    panel.setAttribute("aria-busy", "true");
    let page;
    try {
      page = await api(`api/jobs?status=${state.problemStatus}&limit=15`);
    } finally {
      if (request === state.problemsRequest) panel.removeAttribute("aria-busy");
    }
    // A slower, older response (or one for the tab that was selected before) is dropped.
    if (request !== state.problemsRequest) return;
    const rows = page.jobs.map((job) =>
      el("tr", {},
        el("td", { class: "num" }, jobLink(job.id)),
        el("td", { class: "mono" }, job.task),
        el("td", { class: "queue" }, job.queue),
        el("td", { class: "num" }, `${job.attempts} of ${job.max_attempts}`),
        el("td", {}, el("div", { class: "error-line", title: lastLine(job.last_error) }, lastLine(job.last_error))),
        el("td", { class: "num" }, job.status === "retrying" ? until(job.run_at, now) : ago(job.finished_at || job.run_at, now)),
        READ_ONLY ? null : el("td", { class: "num act" }, el("button", { type: "button", "data-focus-key": `requeue-${job.id}`, onclick: (e) => requeueJob(e.currentTarget, job.id) },
          job.status === "retrying" ? "Run now" : "Requeue")),
      ));
    replaceRows($("problems"), rows, READ_ONLY ? 6 : 7, `No ${state.problemStatus} jobs.`);
  }


  async function requeueJob(button, id) {
    button.disabled = true;
    try {
      await api(`api/jobs/${id}/requeue`, { method: "POST", headers: ACTION_HEADERS });
      toast(`Job #${id} requeued`);
      await renderProblems(new Date());
    } catch (error) {
      toast(`Could not requeue #${id}: ${error.message}`);
      button.disabled = false;
    }
  }

  async function requeueQueue(button, queue, status) {
    const count = state.last?.queues.find((q) => q.queue === queue)?.counts[status] ?? 0;
    if (!window.confirm(`Requeue all ${fmt.format(count)} ${status} job(s) in ${queue}?`)) return;
    button.disabled = true;
    try {
      const result = await api(`api/queues/${encodeURIComponent(queue)}/requeue?status=${status}`, {
        method: "POST", headers: ACTION_HEADERS,
      });
      toast(`Requeued ${fmt.format(result.requeued)} ${status} job(s) in ${queue}`);
      await renderProblems(new Date());
    } catch (error) {
      toast(`Bulk requeue failed: ${error.message}`);
      button.disabled = false;
    }
  }

  async function openJob(id, opener) {
    // The clicked button, not document.activeElement: Safari does not focus buttons on click.
    state.drawerReturn = opener.closest("section");
    let job;
    try { job = await api(`api/jobs/${id}`); } catch (error) { toast(error.message); return; }
    $("drawer-title").replaceChildren(`Job #${job.id} `, el("span", { class: `pill ${job.status}` }, job.status));
    const meta = [
      ["task", job.task], ["queue", job.queue], ["priority", job.priority],
      ["attempts", `${job.attempts} of ${job.max_attempts}`], ["created", job.created_at],
      ["run at", job.run_at], ["started", job.started_at || "–"], ["finished", job.finished_at || "–"],
      ["worker", job.locked_by || "–"], ["idempotency key", job.idempotency_key || "–"],
    ];
    $("drawer-meta").replaceChildren(...meta.flatMap(([k, v]) => [el("dt", {}, k), el("dd", {}, String(v))]));
    $("drawer-payload").textContent = JSON.stringify(job.payload, null, 2);
    $("drawer-result").textContent = job.result === null ? "–" : JSON.stringify(job.result, null, 2);
    $("drawer-error").textContent = job.last_error || "–";
    $("drawer-error").classList.toggle("error", Boolean(job.last_error));
    state.drawerJob = job.id;
    const drawer = $("drawer");
    if (!drawer.open) drawer.showModal(); // modal: focus stays inside, Escape closes it
    $("drawer-close").focus();
  }


  function render(data) {
    state.last = data;
    renderKpis(data);
    renderChart(data.stats.throughput);
    renderQueues(data);
    renderWorkers(data);
    renderLeases(data);
    renderFeed(data);
    renderPeriodic(data);
    renderTabs(data);
    settleMeters();
    // Refresh the problems list every few snapshots, and sooner when its count changes,
    // but at most every other snapshot: each refresh is a query of this tab's own.
    const count = data.totals[state.problemStatus] || 0;
    const since = state.ticks - state.problemsAt;
    if (since >= PROBLEMS_EVERY || (count !== state.problemCount && since >= 2)) {
      state.problemCount = count;
      state.problemsAt = state.ticks;
      renderProblems(new Date(data.now)).catch(() => {});
    }
    state.ticks++;
  }

  const clock = new Intl.DateTimeFormat(undefined, { hour: "2-digit", minute: "2-digit", second: "2-digit" });

  function setStatus(kind, text) {
    $("live-dot").className = `dot ${kind}`;
    const label = $("live-text");
    label.className = kind === "error" ? "error" : "";
    // role="status" announces every change, so only write when the text differs.
    if (label.textContent !== text) label.textContent = text;
  }

  // The figures stay on screen when the connection drops: dim them and say how old they are.
  function connectionLost(reason) {
    document.body.dataset.stale = "true";
    if (state.lastAt) {
      setStatus("error", `${reason} · last update ${clock.format(state.lastAt)}`);
      return;
    }
    setStatus("error", reason);
    // Nothing has loaded yet: replace the "Loading…" placeholders with the cause.
    for (const cell of document.querySelectorAll("main .empty")) {
      if (cell.dataset.placeholder !== undefined || cell.textContent === "Loading…") {
        cell.dataset.placeholder = "";
        cell.textContent = `No data yet: ${reason}.`;
      }
    }
  }

  function receive(data, via) {
    render(data);
    state.lastAt = new Date();
    delete document.body.dataset.stale;
    setStatus("live", `live, ${via}`);
  }

  async function poll() {
    try {
      receive(await api("api/live"), "polling");
    } catch (error) {
      connectionLost(`disconnected (${error.message})`);
    }
    if (!state.paused && !state.source) state.pollTimer = setTimeout(poll, POLL_MS);
  }

  // A stream can stay open while the server has nothing to send (the database is down, say).
  // After STALE_MS without a snapshot, ask api/live once: it either answers, which also shows
  // the figures, or says what is wrong. The stream is left alone; it resumes by itself.
  async function watchdog() {
    if (state.paused || document.hidden || state.checking) return;
    if (Date.now() - Math.max(state.lastAt ?? 0, state.since) < STALE_MS) return;
    state.checking = true;
    state.since = Date.now(); // the next check waits another STALE_MS
    try {
      const data = await api("api/live");
      if (!state.paused && !document.hidden) receive(data, "polling");
    } catch (error) {
      if (!state.paused && !document.hidden) connectionLost(`disconnected (${error.message})`);
    } finally {
      state.checking = false;
    }
  }

  function connect() {
    stop();
    state.since = Date.now();
    if (typeof EventSource === "undefined") { poll(); return; }
    const source = new EventSource("api/stream");
    state.source = source;
    source.onmessage = (event) => receive(JSON.parse(event.data), "streaming");
    source.onerror = () => {
      if (source.readyState === EventSource.CLOSED) {
        // the server refused the stream (e.g. too many viewers): fall back to polling
        stop();
        poll();
      } else {
        connectionLost("cannot reach the server, retrying");
      }
    };
  }

  function stop() {
    if (state.source) { state.source.close(); state.source = null; }
    clearTimeout(state.pollTimer);
  }

  $("pause").addEventListener("click", (event) => {
    state.paused = !state.paused;
    event.currentTarget.textContent = state.paused ? "Resume" : "Pause";
    event.currentTarget.setAttribute("aria-pressed", String(state.paused));
    if (state.paused) { stop(); setStatus("", "paused"); } else { setStatus("", "resuming…"); connect(); }
  });

  const tabs = [...document.querySelectorAll(".tabs [role=tab]")];

  function selectTab(tab) {
    state.problemStatus = tab.dataset.status;
    for (const t of tabs) {
      const selected = t === tab;
      t.setAttribute("aria-selected", String(selected));
      t.tabIndex = selected ? 0 : -1;
    }
    $("problems-panel").setAttribute("aria-labelledby", tab.id);
    if (state.last) renderTabs(state.last);
    renderProblems(state.last ? new Date(state.last.now) : new Date()).catch(() => {});
  }

  tabs.forEach((tab, i) => {
    tab.addEventListener("click", () => selectTab(tab));
    tab.addEventListener("keydown", (event) => {
      const next = { ArrowRight: i + 1, ArrowLeft: i - 1, Home: 0, End: tabs.length - 1 }[event.key];
      if (next === undefined) return;
      event.preventDefault();
      const target = tabs[(next + tabs.length) % tabs.length];
      target.focus();
      selectTab(target);
    });
  });

  const drawer = $("drawer");
  $("drawer-close").addEventListener("click", () => drawer.close());
  // A click on the backdrop lands on the <dialog> itself, outside its content box.
  drawer.addEventListener("click", (event) => {
    if (event.target !== drawer) return;
    const box = drawer.getBoundingClientRect();
    const inside = event.clientX >= box.left && event.clientX <= box.right && event.clientY >= box.top && event.clientY <= box.bottom;
    if (!inside) drawer.close();
  });
  drawer.addEventListener("close", () => {
    // The row that opened the drawer has probably been re-rendered since: find its successor,
    // or, if the job has left that table, go back to the table's heading.
    // The same job can be listed in two tables; prefer the one it was opened from.
    const selector = `[data-focus-key="job-${state.drawerJob}"]`;
    const button = state.drawerReturn?.querySelector(selector) ?? document.querySelector(selector);
    const heading = state.drawerReturn?.querySelector("h2");
    if (button) button.focus();
    else if (heading) { heading.tabIndex = -1; heading.focus(); }
  });
  let resizeTimer;
  window.addEventListener("resize", () => {
    clearTimeout(resizeTimer);
    resizeTimer = setTimeout(() => { if (state.last) renderChart(state.last.stats.throughput); }, 120);
  });
  document.addEventListener("visibilitychange", () => {
    if (state.paused) return;
    if (document.hidden) stop(); else connect();
  });

  setInterval(watchdog, 1000);
  connect();
})();
