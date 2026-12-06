"use strict";

(() => {
  const POLL_MS = 2000;
  const STALE_MS = 3500; // no snapshot for this long: the page is not live, find out why
  const PROBLEMS_EVERY = 4; // refresh the problems table every Nth snapshot
  const FEED_ITEMS = 12;
  const FRESH_MAX = 3; // highlight at most this many new feed rows per update
  const MARKS_MAX = 80; // waiting jobs drawn per queue; the rest is a number
  const SLOTS_MAX = 16; // slots drawn per worker
  const FLIGHTS_MAX = 8; // marks sent across a gate per snapshot and direction
  const TAPE_SPAN = 60; // seconds of finished jobs on the tape
  const TAPE_MARKS = 18; // marks per second before one mark stands for several jobs
  const LOST_SHOWN_S = 90; // a lost worker keeps its bay this long after its last heartbeat
  const RECOVERED_MS = 20000; // how long a re-claimed job is marked as recovered
  const READ_ONLY = document.body.dataset.readOnly === "true";
  const ACTION_HEADERS = { "X-PgQueue-Action": "1" };
  const motion = window.matchMedia("(prefers-reduced-motion: reduce)");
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
    seenFeed: new Set(),
    firstFeed: true,
    drawerJob: null,
    drawerReturn: null,
    lastAt: null,
    since: Date.now(), // when the current connection attempt started
    checking: false,
    serverAt: 0, // the snapshot's own clock (ms)
    previousAt: 0, // the clock of the snapshot before, to tell new claims from old jobs
    rejoined: true, // the first snapshot after (re)connecting: nothing to animate against
    clockOffset: 0, // browser clock minus server clock
    bays: new Map(), // worker id -> bay elements and its slot assignment
    strips: new Map(), // "id:attempt" -> strip elements and the job it shows
    running: new Map(), // job id -> where it ran in the previous snapshot
    orphans: new Map(), // job id -> worker it was taken from after that worker went silent
    marksShown: new Map(), // queue -> waiting marks drawn last time
    outcomes: { retrying: null, stopped: null },
    tape: { scale: 1, colors: null },
  };
  const $ = (id) => document.getElementById(id);
  const fmt = new Intl.NumberFormat();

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

  // The server's clock, moved on between snapshots so leases and the tape keep running.
  // It stops when the page stops receiving: paused or stale figures do not pretend to move.
  function serverNow() {
    if (state.paused || document.body.dataset.stale === "true") return state.serverAt;
    // Polling brings a snapshot every POLL_MS plus the round trip; STALE_MS covers both.
    return Math.min(Date.now() - state.clockOffset, state.serverAt + STALE_MS);
  }

  // A cheap deterministic hash in [0, 1), so a mark keeps its place from frame to frame.
  function hash(n) {
    const x = Math.sin(n * 12.9898) * 43758.5453;
    return x - Math.floor(x);
  }

  function restart(node, cls) {
    node.classList.remove(cls);
    void node.offsetWidth; // let the animation run again
    node.classList.add(cls);
  }


  /* Lane heads: the figures someone acts on, each next to the lane it describes. */

  function renderFigures(data) {
    const t = data.totals;
    const s = data.stats;
    const stopped = t.dead + t.failed;
    const alive = data.workers.filter((w) => w.alive).length;
    const lost = data.workers.length - alive;
    setText("fig-waiting", fmt.format(t.queued + t.retrying));
    setText("fig-wait", data.queues.length ? seconds(Math.max(...data.queues.map((q) => q.lag_seconds))) : "–");
    setText("fig-alive", fmt.format(alive), ["attention", data.workers.length > 0 && alive === 0]);
    setText("fig-alive-unit", data.workers.length ? `of ${fmt.format(data.workers.length)} alive${lost ? `, ${fmt.format(lost)} lost` : ""}` : "alive", ["attention", lost > 0]);
    setText("stat-pickup", pair(s.pickup));
    setText("stat-run", pair(s.run));
    setText("stat-rate", s.jobs_per_second.toFixed(1));
    setText("stat-retries", fmt.format(s.retries));
    setText("out-retrying", fmt.format(t.retrying), ["attention", t.retrying > 0]);
    setText("out-stopped", fmt.format(stopped), ["attention", stopped > 0]);
    // A count that went up gets a short flash on its row, after the flights have landed.
    const bumps = [["retrying", t.retrying, "out-retrying-box"], ["stopped", stopped, "out-stopped-box"]];
    for (const [key, value, box] of bumps) {
      const before = state.outcomes[key];
      state.outcomes[key] = value;
      if (before !== null && value > before && !motion.matches) setTimeout(() => restart($(box), "hit"), 450);
    }
  }


  /* Queues lane: waiting jobs as marks, oldest nearest the workers. */

  function renderQueues(data) {
    const rows = data.queues.flatMap((q) => {
      const waiting = q.counts.queued + q.counts.retrying;
      const shown = Math.min(waiting, MARKS_MAX);
      const retrying = Math.min(q.counts.retrying, shown);
      const before = state.marksShown.get(q.queue);
      state.marksShown.set(q.queue, shown);
      const fresh = before === undefined ? 0 : Math.max(0, shown - before);
      const marks = [];
      for (let i = 0; i < shown; i++) {
        const isRetry = i >= shown - retrying;
        marks.push(el("i", { class: `mark${isRetry ? " retrying" : ""}${i >= shown - fresh ? " new" : ""}` }));
      }
      if (waiting > shown) marks.push(el("span", { class: "more" }, `+${fmt.format(waiting - shown)}`));
      return [
        el("tr", { class: shown ? "has-marks" : "", "data-queue": q.queue },
          el("th", { scope: "row" }, q.queue),
          el("td", { class: `num waiting ${waiting === 0 ? "zero" : ""}` }, fmt.format(waiting),
            q.counts.retrying ? el("span", { class: "of" }, `${fmt.format(q.counts.retrying)} retrying`) : null),
          el("td", { class: `num ${q.lag_seconds === 0 ? "zero" : ""}` }, seconds(q.lag_seconds)),
          num(q.counts.dead + q.counts.failed, "failed")),
        shown ? el("tr", { class: "row", "aria-hidden": "true" },
          el("td", { class: "marks-cell", colspan: 4 }, el("span", { class: "marks", "data-queue": q.queue }, marks))) : null,
      ].filter(Boolean);
    });
    replaceRows($("queues"), rows, 4, ["No jobs yet. Jobs show up here once something calls ", el("code", {}, "enqueue()"), "."]);
  }


  /* Workers lane: one bay per worker, one strip per running job. */

  function workerState(w, now) {
    if (!w.alive) return "lost";
    const age = (now - Date.parse(w.last_seen_at)) / 1000;
    // Heartbeats come every lease/3 by default; two missed ones and the worker is presumed gone.
    return age > (2 * w.lease_seconds) / 3 + 1 ? "silent" : "ok";
  }

  function beatText(w, kind, now) {
    const age = Math.max(0, (now - Date.parse(w.last_seen_at)) / 1000);
    if (kind === "lost") return `lost, last heartbeat ${ago(w.last_seen_at, now)}`;
    if (kind === "silent") return `no heartbeat for ${Math.round(age)} s`;
    return age < 1 ? "heartbeat just now" : `heartbeat ${Math.round(age)} s ago`;
  }

  function makeBay(w) {
    const li = el("li", { class: "bay" });
    const id = el("span", { class: "id" });
    const host = el("span", { class: "host" });
    const pulse = el("span", { class: "pulse", "aria-hidden": "true" });
    const beat = el("span", { class: "beat-text" });
    const use = el("span", { class: "use" });
    const done = el("span", { class: "done" });
    const failed = el("span");
    const slots = el("ol", { class: "slots", "aria-label": "Slots" });
    li.append(
      el("div", { class: "bay-head" }, el("span", { class: "bay-name" }, id, host), el("span", { class: "bay-beat" }, pulse, beat)),
      slots,
      el("div", { class: "bay-foot" }, use, el("span", {}, done, failed)),
    );
    return { li, id, host, pulse, beat, use, done, failed, slots, assigned: [], lastSeen: w.last_seen_at };
  }

  function makeStrip(job) {
    const sid = el("span", { class: "sid" }, `#${job.id}`);
    const att = el("span", { class: "att" });
    const task = el("span", { class: "task" }, job.task);
    const tag = el("span", { class: "tag" });
    const fill = el("span", { class: "fill" });
    const left = el("span", { class: "left" });
    const button = el("button", {
      type: "button",
      class: "strip",
      "data-focus-key": `job-${job.id}`,
      onclick: (event) => openJob(job.id, event.currentTarget),
      onanimationend: (event) => event.currentTarget.classList.remove("entering"),
    }, sid, att, task, tag, el("span", { class: "lease", "aria-hidden": "true" }, el("span", { class: "bar" }, fill), left));
    return { button, att, tag, fill, left, shown: null, leftText: "", level: "" };
  }

  function stripLabel(job, now, recoveredFrom) {
    const running = seconds(Math.max(0, (now - Date.parse(job.started_at)) / 1000));
    const from = recoveredFrom ? `, recovered from worker ${recoveredFrom}` : "";
    return `Job #${job.id}, ${job.task} in ${job.queue}, attempt ${job.attempts} of ${job.max_attempts}, running for ${running}${from}. Show details.`;
  }

  // Where a job that left the running list went, as far as the snapshot tells.
  function destination(id, feedById, fromSilent) {
    const item = feedById.get(id);
    if (item && (item.status === "dead" || item.status === "failed")) return "stopped";
    if (item && item.status === "retrying") return "retry";
    if (item && item.status === "succeeded") return "ok";
    // Not in the feed (it only holds the latest few): a job taken from a silent worker was
    // reaped, anything else most likely finished.
    return fromSilent ? "retry" : "ok";
  }

  function renderWorkers(data) {
    const now = state.serverAt;
    const board = $("board");
    const list = $("workers");
    const animate = !state.rejoined && !motion.matches && !document.hidden;
    // The snapshot lists at most 40 running jobs, most recently started first: a long job can
    // drop off the list without finishing. Only the feed then says that a job really left.
    const listedAll = data.running.length >= 40;
    const focusedStrip = document.activeElement?.classList.contains("strip") ? document.activeElement : null;
    const feedById = new Map(data.feed.map((item) => [item.id, item]));
    const kinds = new Map(data.workers.map((w) => [w.id, workerState(w, now)]));
    const lease = new Map(data.workers.map((w) => [w.id, w.lease_seconds]));
    const byWorker = new Map();
    for (const job of data.running) {
      if (!byWorker.has(job.locked_by)) byWorker.set(job.locked_by, []);
      byWorker.get(job.locked_by).push(job);
    }

    // Jobs that left a slot since the last snapshot: note where they were, for the flights.
    const current = new Map(data.running.map((job) => [job.id, job]));
    const leaving = [];
    for (const [id, was] of state.running) {
      const job = current.get(id);
      if (job && job.attempts === was.attempts && job.locked_by === was.worker) continue;
      const strip = state.strips.get(was.key);
      if (!job && listedAll && !feedById.has(id)) continue;
      const fromSilent = was.kind !== "ok";
      if (fromSilent) state.orphans.set(id, { from: shortId(was.worker), at: Date.now() });
      if (strip && animate) leaving.push({ rect: strip.button.getBoundingClientRect(), to: destination(id, feedById, fromSilent) });
    }

    const shown = data.workers.filter((w) => {
      const kind = kinds.get(w.id);
      return kind !== "lost" || byWorker.has(w.id) || (now - Date.parse(w.last_seen_at)) / 1000 < LOST_SHOWN_S;
    });
    const earlier = data.workers.filter((w) => !shown.includes(w));

    const keep = new Set(shown.map((w) => w.id));
    for (const [id, bay] of state.bays) {
      if (!keep.has(id)) { bay.li.remove(); state.bays.delete(id); }
    }

    const live = new Set();
    const arriving = [];
    shown.forEach((w, index) => {
      let bay = state.bays.get(w.id);
      if (!bay) { bay = makeBay(w); state.bays.set(w.id, bay); }
      const kind = kinds.get(w.id);
      bay.li.dataset.state = kind;
      bay.id.textContent = shortId(w.id);
      bay.id.title = `${w.id} · queues ${w.queues.join(", ")} · lease ${w.lease_seconds} s`;
      bay.host.textContent = `${w.hostname} · pid ${w.pid}`;
      setNodeText(bay.beat, beatText(w, kind, now));
      if (bay.lastSeen !== w.last_seen_at && kind === "ok" && !motion.matches) restart(bay.pulse, "beat");
      bay.lastSeen = w.last_seen_at;
      const jobs = byWorker.get(w.id) || [];
      const held = jobs.length;
      setNodeText(bay.use, kind === "ok"
        // The running list is current; in_flight is as old as the worker's last heartbeat.
        ? `${fmt.format(listedAll ? Math.max(held, w.in_flight) : held)} of ${fmt.format(w.concurrency)} slots in use`
        : held ? `${held} lease${held === 1 ? "" : "s"} running out; another worker's reaper takes them back` : "holds no jobs");
      const hidden = Math.max(0, held - SLOTS_MAX);
      setNodeText(bay.done, `${hidden ? `${fmt.format(hidden)} more running · ` : ""}${fmt.format(w.processed)} done · `);
      setNodeText(bay.failed, `${fmt.format(w.failed)} failed`);
      bay.failed.classList.toggle("failed", w.failed > 0);

      // Keep each job in the slot it took; new jobs take the first free one.
      const count = Math.min(Math.max(w.concurrency, held), SLOTS_MAX);
      const keys = new Set(jobs.map((job) => `${job.id}:${job.attempts}`));
      const assigned = Array.from({ length: count }, (_, i) => (keys.has(bay.assigned[i]) ? bay.assigned[i] : null));
      for (const job of jobs) {
        const key = `${job.id}:${job.attempts}`;
        if (assigned.includes(key)) continue;
        const free = assigned.indexOf(null);
        if (free !== -1) assigned[free] = key;
      }
      bay.assigned = assigned;
      const unlisted = listedAll && kind === "ok" ? Math.max(0, w.in_flight - held) : 0;
      bay.li.classList.toggle("idle", kind !== "ok" && held === 0);

      const slotNodes = [];
      let spare = unlisted;
      for (const key of assigned) {
        if (key === null) {
          const vacant = spare-- > 0 ? "slot unlisted" : "slot vacant";
          slotNodes.push(el("li", { class: vacant, "aria-hidden": "true" }));
          continue;
        }
        const job = jobs.find((j) => `${j.id}:${j.attempts}` === key);
        let strip = state.strips.get(key);
        const isNew = !strip;
        if (!strip) { strip = makeStrip(job); state.strips.set(key, strip); }
        strip.job = job;
        strip.lease = lease.get(w.id) || 30;
        live.add(key);
        const orphan = state.orphans.get(job.id);
        if (isNew && orphan && orphan.from !== shortId(w.id)) strip.recovered = { from: orphan.from, until: Date.now() + RECOVERED_MS };
        const recovered = strip.recovered && strip.recovered.until > Date.now() ? strip.recovered.from : null;
        strip.button.classList.toggle("recovered", Boolean(recovered));
        setNodeText(strip.tag, recovered ? `recovered from ${recovered}` : "");
        setNodeText(strip.att, `${job.attempts}/${job.max_attempts}`);
        strip.att.classList.toggle("again", job.attempts > 1);
        strip.button.setAttribute("aria-label", stripLabel(job, now, recovered));
        const claimedNow = Date.parse(job.started_at) > state.previousAt - 250;
        if (isNew && animate && claimedNow) {
          strip.button.classList.add("entering");
          arriving.push({ strip, queue: job.queue });
        }
        const slot = strip.button.parentElement?.matches(".slot") ? strip.button.parentElement : el("li", { class: "slot" });
        slot.className = "slot";
        if (strip.button.parentElement !== slot) slot.append(strip.button);
        slotNodes.push(slot);
      }
      keepFocus(bay.slots, () => {
        // Move nodes only where the order changed, so focused strips stay in the document.
        slotNodes.forEach((node, i) => { if (bay.slots.children[i] !== node) bay.slots.insertBefore(node, bay.slots.children[i] || null); });
        while (bay.slots.children.length > slotNodes.length) bay.slots.lastElementChild.remove();
      });
      if (list.children[index] !== bay.li) list.insertBefore(bay.li, list.children[index] || null);
    });
    for (const [key, strip] of state.strips) {
      if (!live.has(key)) { strip.button.closest(".slot")?.remove(); state.strips.delete(key); }
    }
    // The focused strip's job finished: keep the keyboard in this lane rather than on <body>.
    if (focusedStrip && !focusedStrip.isConnected && !$("drawer").open) {
      const heading = $("h-workers");
      heading.tabIndex = -1;
      heading.focus();
    }
    list.querySelectorAll(":scope > .empty").forEach((node) => node.remove());
    if (!shown.length) {
      list.replaceChildren(el("li", { class: "empty" }, "No worker has checked in. Start one with ", el("code", {}, "pgqueue worker yourapp.jobs:app"), "."));
    }

    const lostLine = $("lost-earlier");
    if (earlier.length) {
      const names = earlier.slice(-4).reverse().map((w) => [el("span", { class: "mono", title: w.id }, shortId(w.id)), ` (${ago(w.last_seen_at, now)})`]);
      const parts = names.flatMap((n, i) => (i ? [", ", ...n] : n));
      lostLine.replaceChildren(`Lost earlier: `, ...parts, earlier.length > 4 ? `, and ${earlier.length - 4} more` : "", ".");
      lostLine.hidden = false;
    } else {
      lostLine.hidden = true;
    }

    state.running = new Map(data.running.map((job) => [job.id, {
      key: `${job.id}:${job.attempts}`, attempts: job.attempts, worker: job.locked_by, kind: kinds.get(job.locked_by) || "ok",
    }]));
    for (const [id, orphan] of state.orphans) if (Date.now() - orphan.at > 120000) state.orphans.delete(id);
    if (animate) fly(board, leaving, arriving);
    updateLeases(serverNow());
  }

  function setNodeText(node, text) {
    if (node.textContent !== text) node.textContent = text;
  }


  /* Flights: a mark carries each job across a gate, so the board shows movement, not just
     a new state. Only a few per snapshot; the counts carry the rest. */

  function fly(board, leaving, arriving) {
    const origin = board.getBoundingClientRect();
    const layer = $("flights");
    const centre = (rect) => [rect.left + rect.width / 2 - origin.left, rect.top + rect.height / 2 - origin.top];
    const launch = (cls, from, to, delay) => {
      const dot = el("i", { class: `flight ${cls}` });
      layer.append(dot);
      const animation = dot.animate([
        { transform: `translate(${from[0]}px, ${from[1]}px)`, opacity: 1 },
        { transform: `translate(${to[0]}px, ${to[1]}px)`, opacity: 1, offset: 0.88 },
        { transform: `translate(${to[0]}px, ${to[1]}px)`, opacity: 0 },
      ], { duration: 560, delay, easing: "cubic-bezier(0.77, 0, 0.175, 1)", fill: "backwards" });
      animation.onfinish = () => dot.remove();
      animation.oncancel = () => dot.remove();
    };
    const tape = $("tape").getBoundingClientRect();
    const targets = {
      ok: () => [tape.left - origin.left + 6, tape.top - origin.top + 10 + Math.random() * (tape.height - 20)],
      retry: () => centre($("out-retrying-box").getBoundingClientRect()),
      stopped: () => centre($("out-stopped-box").getBoundingClientRect()),
    };
    leaving.slice(0, FLIGHTS_MAX).forEach((job, i) => {
      launch(`to-${job.to === "ok" ? "ok" : job.to === "retry" ? "retry" : "stopped"}`, centre(job.rect), targets[job.to](), i * 35);
    });
    arriving.slice(0, FLIGHTS_MAX).forEach(({ strip, queue }, i) => {
      const marks = document.querySelector(`.marks[data-queue="${CSS.escape(queue)}"]`);
      const row = document.querySelector(`tr[data-queue="${CSS.escape(queue)}"]`);
      const source = (marks && marks.firstElementChild) || row;
      if (!source) return;
      const from = centre(source.getBoundingClientRect());
      // Aim at the left end of the strip, where it is clipped in.
      const rect = strip.button.getBoundingClientRect();
      launch("to-slot", from, [rect.left - origin.left + 4, rect.top - origin.top + rect.height / 2], i * 35);
    });
  }


  /* Leases: drained by the clock, topped up by heartbeats. A top-up moves quickly up to the
     new level rather than jumping; draining follows the clock exactly. */

  function updateLeases(now) {
    for (const strip of state.strips.values()) {
      const job = strip.job;
      if (!job) continue;
      const left = (Date.parse(job.locked_until) - now) / 1000;
      const level = Math.max(0, Math.min(1, left / strip.lease));
      if (strip.shown === null || level <= strip.shown || motion.matches) strip.shown = level;
      else strip.shown += (level - strip.shown) * 0.22;
      strip.fill.style.transform = `scaleX(${strip.shown.toFixed(4)})`;
      const text = left > 0 ? `${Math.ceil(left)} s` : "expired";
      if (text !== strip.leftText) { strip.left.textContent = text; strip.leftText = text; }
      const cls = left <= 0 ? "expired" : level < 0.4 ? "low" : "";
      if (cls !== strip.level) {
        strip.button.classList.toggle("expired", cls === "expired");
        strip.button.classList.toggle("low", cls === "low");
        strip.level = cls;
      }
    }
  }


  /* Finished lane: the tape. Each second of the throughput window prints its finished jobs
     as marks at the left edge; they age to the right. */

  function tapeColors() {
    const css = getComputedStyle(document.documentElement);
    state.tape.colors = { ok: css.getPropertyValue("--succeeded").trim(), fail: css.getPropertyValue("--stopped").trim() };
  }

  function sizeTape() {
    const canvas = $("tape-canvas");
    const ratio = window.devicePixelRatio || 1;
    const width = Math.round(canvas.clientWidth * ratio);
    const height = Math.round(canvas.clientHeight * ratio);
    if (canvas.width !== width || canvas.height !== height) { canvas.width = width; canvas.height = height; }
    return ratio;
  }

  function summariseTape(points) {
    let total = 0;
    let failed = 0;
    let peak = 0;
    for (const p of points.slice(-TAPE_SPAN)) {
      total += p.succeeded + p.failed;
      failed += p.failed;
      peak = Math.max(peak, p.succeeded + p.failed);
    }
    state.tape.scale = Math.max(1, Math.ceil(peak / TAPE_MARKS));
    setText("tape-scale", state.tape.scale === 1 ? "one mark per job" : `one mark per ${state.tape.scale} jobs`);
    $("tape").setAttribute("aria-label", `Finished jobs over the last minute: ${fmt.format(total)}, of which ${fmt.format(failed)} failed or dead; peak ${fmt.format(peak)} per second`);
  }

  function drawTape(now) {
    if (!state.last) return;
    const canvas = $("tape-canvas");
    const ratio = sizeTape();
    const ctx = canvas.getContext("2d");
    const width = canvas.width / ratio;
    const height = canvas.height / ratio;
    if (!state.tape.colors) tapeColors();
    ctx.setTransform(ratio, 0, 0, ratio, 0, 0);
    ctx.clearRect(0, 0, width, height);
    const pad = 6;
    const span = width - pad * 2;
    const scale = state.tape.scale;
    const fails = [];
    ctx.fillStyle = state.tape.colors.ok;
    for (const p of state.last.stats.throughput) {
      const second = Date.parse(p.second);
      const age = (now - second) / 1000;
      if (age > TAPE_SPAN + 1 || age < 0) continue;
      const okMarks = p.succeeded ? Math.max(1, Math.round(p.succeeded / scale)) : 0;
      const failMarks = p.failed ? Math.max(1, Math.round(p.failed / scale)) : 0;
      const seed = second / 1000;
      for (let i = 0; i < okMarks + failMarks; i++) {
        const markAge = age - hash(seed * 131 + i);
        if (markAge < 0 || markAge > TAPE_SPAN) continue;
        const x = pad + (markAge / TAPE_SPAN) * span;
        const y = 6 + hash(seed * 977 + i * 7 + 3) * (height - 12);
        if (i >= okMarks) { fails.push([x, y, markAge]); continue; }
        ctx.globalAlpha = 1 - 0.5 * (markAge / TAPE_SPAN);
        ctx.fillRect(x - 5, y - 1.25, 10, 2.5);
      }
    }
    ctx.strokeStyle = state.tape.colors.fail;
    ctx.lineWidth = 2;
    for (const [x, y, markAge] of fails) {
      ctx.globalAlpha = 1 - 0.4 * (markAge / TAPE_SPAN);
      ctx.beginPath();
      ctx.moveTo(x - 3.5, y - 3.5); ctx.lineTo(x + 3.5, y + 3.5);
      ctx.moveTo(x + 3.5, y - 3.5); ctx.lineTo(x - 3.5, y + 3.5);
      ctx.stroke();
    }
    ctx.globalAlpha = 1;
  }

  function frame() {
    if (!document.hidden && state.last && !motion.matches) {
      const now = serverNow();
      updateLeases(now);
      drawTape(now);
    }
    requestAnimationFrame(frame);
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
        el("span", { class: `state ${item.status}` }, item.status),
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
    $("drawer-title").replaceChildren(`Job #${job.id} `, el("span", { class: `state ${job.status}` }, job.status));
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
    state.previousAt = state.rejoined ? Date.parse(data.now) : state.serverAt;
    state.serverAt = Date.parse(data.now);
    state.clockOffset = Date.now() - state.serverAt;
    renderFigures(data);
    renderQueues(data);
    renderWorkers(data);
    summariseTape(data.stats.throughput);
    drawTape(serverNow());
    renderFeed(data);
    renderPeriodic(data);
    renderTabs(data);
    state.rejoined = false;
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
    delete document.body.dataset.stale;
    render(data);
    state.lastAt = new Date();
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
    // What happened while the page was hidden or paused is not replayed as movement.
    state.rejoined = true;
    state.orphans.clear();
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
    // The strip or row that opened the drawer has probably been re-rendered since: find its
    // successor, or, if the job has left that list, go back to the section's heading.
    // The same job can be listed twice; prefer the section it was opened from.
    const selector = `[data-focus-key="job-${state.drawerJob}"]`;
    const button = state.drawerReturn?.querySelector(selector) ?? document.querySelector(selector);
    const heading = state.drawerReturn?.querySelector("h2");
    if (button) button.focus();
    else if (heading) { heading.tabIndex = -1; heading.focus(); }
  });
  let resizeTimer;
  window.addEventListener("resize", () => {
    clearTimeout(resizeTimer);
    resizeTimer = setTimeout(() => drawTape(serverNow()), 120);
  });
  window.matchMedia("(prefers-color-scheme: dark)").addEventListener("change", () => { tapeColors(); drawTape(serverNow()); });
  document.addEventListener("visibilitychange", () => {
    if (state.paused) return;
    if (document.hidden) stop(); else connect();
  });

  setInterval(watchdog, 1000);
  requestAnimationFrame(frame);
  connect();
})();
