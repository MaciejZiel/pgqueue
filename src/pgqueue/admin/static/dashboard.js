"use strict";

(() => {
  const POLL_MS = 2000;
  const STALE_MS = 3500; // no snapshot for this long: the page is not live, find out why
  const PROBLEMS_EVERY = 4; // refresh the problems table every Nth snapshot
  const FEED_ITEMS = 10;
  const RENDER_MS = 1500; // the board is redrawn at most this often, however fast snapshots come
  const MARKS_MAX = 36; // waiting jobs drawn per queue, one line; the rest is a number
  const SLOTS_MAX = 16; // slots drawn per worker
  const LINGER_MS = 2500; // a job that left its slot stays there this long, saying how it ended
  const FADE_MS = 400;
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
    drawerJob: null,
    drawerReturn: null,
    lastAt: null,
    since: Date.now(), // when the current connection attempt started
    checking: false,
    serverAt: 0, // the snapshot's own clock (ms)
    rejoined: true, // the first snapshot after (re)connecting: nothing to animate against
    clockOffset: 0, // browser clock minus server clock
    bays: new Map(), // worker id -> bay elements and its slots
    strips: new Map(), // "id:attempt" -> strip elements and the job it shows
    orphans: new Map(), // job id -> worker it was taken from after that worker went silent
    baysHeight: 0, // the tallest the workers lane has been: it does not shrink back
    pending: null, // the newest snapshot not drawn yet
    renderTimer: null,
    renderedAt: 0,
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

  // Keep one node (or a few) per key in `container`, in the order of `items`. A node is made
  // once and then only updated; nodes whose key is gone are removed. A section is never rebuilt,
  // so hover, focus, selection and scroll position survive every snapshot.
  function keyed(container, items, key, make, update, emptyText) {
    if (!container.keyed) {
      container.keyed = new Map();
      container.replaceChildren(); // the "Loading…" placeholder
    }
    const map = container.keyed;
    const want = new Set(items.map(key));
    const focusKey = container.contains(document.activeElement) ? document.activeElement.dataset.focusKey : null;
    // Gone nodes leave first, so the ones that stay are not moved (moving a node drops focus).
    for (const [k, nodes] of map) {
      if (!want.has(k)) { nodes.forEach((node) => node.remove()); map.delete(k); }
    }
    let prev = null;
    for (const item of items) {
      const k = key(item);
      let nodes = map.get(k);
      if (!nodes) { nodes = [make(item)].flat(); map.set(k, nodes); }
      update(nodes, item);
      for (const node of nodes) {
        const next = prev ? prev.nextSibling : container.firstChild;
        if (node !== next) container.insertBefore(node, next);
        prev = node;
      }
    }
    // preventScroll: a re-render must never move the page under the reader.
    if (focusKey && !container.contains(document.activeElement)) {
      container.querySelector(`[data-focus-key="${CSS.escape(focusKey)}"]`)?.focus({ preventScroll: true });
    }
    if (emptyText === null) return; // a list that is simply empty, like the bulk actions
    if (!container.emptyNode) {
      const cell = el(container.tagName === "TBODY" ? "td" : "span", { class: "empty" });
      if (container.tagName === "TBODY") cell.colSpan = container.closest("table").tHead.rows[0].cells.length;
      container.emptyNode = container.tagName === "TBODY" ? el("tr", { class: "empty-row" }, cell) : el("li", { class: "empty" }, cell);
      container.emptyCell = cell;
    }
    if (items.length) container.emptyNode.remove();
    else {
      container.emptyCell.replaceChildren(...[emptyText].flat());
      if (!container.emptyNode.isConnected) container.append(container.emptyNode);
    }
  }

  function setCell(node, text, cls) {
    if (node.textContent !== text) node.textContent = text;
    if (cls !== undefined && node.className !== cls) node.className = cls;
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

  // The server's clock, moved on between snapshots so lease bars keep draining.
  // It stops when the page stops receiving: paused or stale figures do not pretend to move.
  function serverNow() {
    if (state.paused || document.body.dataset.stale === "true") return state.serverAt;
    // Polling brings a snapshot every POLL_MS plus the round trip; STALE_MS covers both.
    return Math.min(Date.now() - state.clockOffset, state.serverAt + STALE_MS);
  }




  /* The status sentence: the first thing read. Red only when something needs a person. */

  function renderVerdict(data) {
    const now = state.serverAt;
    const t = data.totals;
    const waiting = t.queued + t.retrying;
    const oldest = data.queues.length ? Math.max(...data.queues.map((q) => q.lag_seconds)) : 0;
    const holding = new Set(data.running.map((job) => job.locked_by));
    const alive = data.workers.filter((w) => w.alive).length;
    const silent = data.workers.filter((w) => workerState(w, now) === "silent").length;
    const lostHolding = data.workers.filter((w) => !w.alive && holding.has(w.id)).length;
    const lostRecently = data.workers.filter((w) => !w.alive && (now - Date.parse(w.last_seen_at)) / 1000 < 120).length;
    let head = "Healthy";
    if (!data.workers.length) head = waiting ? "No worker has checked in" : "Idle";
    else if (alive === 0) head = "No worker alive";
    else if (silent || lostHolding) head = "A worker stopped responding";
    else if (oldest > 30) head = "Falling behind";
    const wrong = head !== "Healthy" && head !== "Idle";
    const workers = `${fmt.format(alive)} of ${fmt.format(alive + lostRecently)} workers alive`;
    setText("verdict-head", head);
    setText("verdict-wait", `${fmt.format(waiting)} waiting, oldest ${seconds(oldest)}`);
    setText("verdict-workers", workers);
    $("verdict").classList.toggle("wrong", wrong);
  }

  function renderFigures(data) {
    const t = data.totals;
    const s = data.stats;
    const stopped = t.dead + t.failed;
    setText("fig-waiting", fmt.format(t.queued + t.retrying));
    setText("fig-wait", data.queues.length ? seconds(Math.max(...data.queues.map((q) => q.lag_seconds))) : "–");
    setText("stat-pickup", pair(s.pickup));
    setText("stat-run", pair(s.run));
    setText("stat-rate", s.jobs_per_second.toFixed(1));
    setText("stat-retries", fmt.format(s.retries));
    setText("out-retrying", fmt.format(t.retrying), ["attention", t.retrying > 0]);
    setText("out-stopped", fmt.format(stopped), ["attention", stopped > 0]);
    renderSpark(s.throughput);
  }

  // Finished jobs per second over the window, smoothed over five seconds so it reads as a trend.
  function renderSpark(all) {
    const points = all.slice(0, -1); // the current second is still filling up
    const w = 240;
    const h = 40;
    const totals = points.map((p) => p.succeeded + p.failed);
    const smooth = totals.map((_, i) => {
      const part = totals.slice(Math.max(0, i - 4), i + 1);
      return part.reduce((a, b) => a + b, 0) / part.length;
    });
    const max = Math.max(4, ...smooth);
    const step = w / Math.max(1, smooth.length - 1);
    const line = smooth.map((v, i) => `${i ? "L" : "M"}${(i * step).toFixed(1)} ${(h - 2 - (v / max) * (h - 6)).toFixed(1)}`).join(" ");
    $("spark-line").setAttribute("d", line || `M0 ${h - 2} L${w} ${h - 2}`);
    const failed = points.reduce((n, p) => n + p.failed, 0);
    const total = totals.reduce((a, b) => a + b, 0);
    $("spark").setAttribute("aria-label", `Finished jobs over the last ${points.length} seconds: ${fmt.format(total)}, of which ${fmt.format(failed)} failed or dead`);
  }


  /* Queues lane: waiting jobs as marks, oldest nearest the workers. Every row keeps its height. */

  function setMarks(box, shown, retrying, extra) {
    const marks = box.getElementsByClassName("mark");
    let more = box.querySelector(".more");
    while (marks.length < shown) box.insertBefore(el("i", { class: "mark" }), more);
    while (marks.length > shown) marks[marks.length - 1].remove();
    for (let i = 0; i < marks.length; i++) marks[i].classList.toggle("retrying", i >= shown - retrying);
    if (extra > 0) {
      if (!more) { more = el("span", { class: "more" }); box.append(more); }
      setCell(more, `+${fmt.format(extra)}`);
    } else if (more) more.remove();
  }

  function renderQueues(data) {
    keyed($("queues"), data.queues, (q) => q.queue, (q) => {
      const row = el("tr", { class: "has-marks" },
        el("th", { scope: "row" }, q.queue),
        el("td", { class: "num waiting" }),
        el("td", { class: "num wait" }),
        el("td", { class: "num stopped" }));
      // The marks row repeats the counts as a picture; the retrying count is said in words.
      const marks = el("tr", { class: "row" }, el("td", { class: "marks-cell", colspan: 4 },
        el("div", { class: "marks-line" }, el("span", { class: "of" }), el("span", { class: "marks", "aria-hidden": "true" }))));
      return [row, marks];
    }, ([row, marks], q) => {
      const waiting = q.counts.queued + q.counts.retrying;
      const stopped = q.counts.dead + q.counts.failed;
      const cells = row.cells;
      cells[1].classList.toggle("zero", waiting === 0);
      setCell(cells[1], fmt.format(waiting));
      setCell(marks.querySelector(".of"), q.counts.retrying ? `${fmt.format(q.counts.retrying)} retrying` : "");
      setCell(cells[2], seconds(q.lag_seconds), `num wait${q.lag_seconds === 0 ? " zero" : ""}`);
      setCell(cells[3], fmt.format(stopped), `num stopped ${stopped === 0 ? "zero" : "failed"}`);
      const shown = Math.min(waiting, MARKS_MAX);
      setMarks(marks.querySelector(".marks"), shown, Math.min(q.counts.retrying, shown), waiting - shown);
    }, ["No jobs yet. Jobs show up here once something calls ", el("code", {}, "enqueue()"), "."]);
  }


  /* Workers lane: one bay per worker, a fixed grid of cells, one strip per running job.
     A job that leaves stays in its cell for a moment, saying how it ended, then fades; a bay
     that is hovered or focused, or any bay while the drawer is open, is not updated. */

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
    return age < 1.5 ? "heartbeat just now" : `heartbeat ${Math.round(age)} s ago`;
  }

  function makeBay() {
    const li = el("li", { class: "bay" });
    const id = el("span", { class: "id" });
    const host = el("span", { class: "host" });
    const beat = el("span", { class: "beat-text" });
    const use = el("span", { class: "use" });
    const done = el("span", { class: "done" });
    const failed = el("span");
    const cells = el("ol", { class: "slots", "aria-label": "Running jobs" });
    li.append(
      el("div", { class: "bay-head" }, el("span", { class: "bay-name" }, id, host), el("span", { class: "bay-beat" }, el("span", { class: "pulse", "aria-hidden": "true" }), beat)),
      cells,
      el("div", { class: "bay-foot" }, use, el("span", {}, done, failed)),
    );
    const bay = { li, id, host, beat, use, done, failed, cells, slots: [], hold: false };
    // Hold the bay still while someone points at it or tabs through it.
    li.addEventListener("pointerenter", () => { bay.hold = true; });
    li.addEventListener("pointerleave", () => { bay.hold = li.contains(document.activeElement); });
    li.addEventListener("focusin", () => { bay.hold = true; });
    li.addEventListener("focusout", (event) => { if (!li.contains(event.relatedTarget)) bay.hold = false; });
    return bay;
  }

  function makeStrip(job) {
    const fill = el("span", { class: "fill" });
    const left = el("span", { class: "left" });
    const att = el("span", { class: "att" });
    const tag = el("span", { class: "tag" });
    const button = el("button", {
      type: "button",
      class: "strip",
      "data-focus-key": `job-${job.id}`,
      onclick: (event) => openJob(job.id, event.currentTarget),
    }, el("span", { class: "sid" }, `#${job.id}`), att, el("span", { class: "task" }, job.task), tag,
    el("span", { class: "lease", "aria-hidden": "true" }, el("span", { class: "bar" }, fill), left));
    return { button, att, tag, fill, left, job, lease: 30, shown: null, leftText: "", level: "", ended: null };
  }

  const ENDED = {
    ok: ["done", "succeeded"],
    retry: ["retrying", "will be retried"],
    stopped: ["failed", "failed or dead"],
    gone: ["finished", "finished"],
  };

  // How a job that left a slot ended, as far as the snapshot tells.
  function outcome(job, feedById, fromSilent) {
    let item = feedById.get(job.id);
    // The feed holds a job's latest state: a later attempt means this one is being retried.
    if (item && item.attempts > job.attempts) return "retry";
    if (item && item.attempts !== job.attempts) item = undefined;
    if (item && (item.status === "dead" || item.status === "failed")) return "stopped";
    if (item && item.status === "retrying") return "retry";
    if (item && item.status === "succeeded") return "ok";
    // Not in the feed (it holds only the latest few): a job taken from a silent worker was
    // reaped; for anything else the page does not know.
    return fromSilent ? "retry" : "gone";
  }

  function stripLabel(job, now, recoveredFrom) {
    const running = seconds(Math.max(0, (now - Date.parse(job.started_at)) / 1000));
    const from = recoveredFrom ? `, recovered from worker ${recoveredFrom}` : "";
    return `Job #${job.id}, ${job.task} in ${job.queue}, attempt ${job.attempts} of ${job.max_attempts}, running for ${running}${from}. Show details.`;
  }

  function endStrip(strip, kind, job) {
    const [word, said] = ENDED[kind];
    strip.ended = kind;
    strip.button.classList.add("ended", `ended-${kind}`);
    strip.button.classList.remove("low", "expired");
    strip.left.textContent = word;
    strip.fill.style.transform = "scaleX(0)";
    strip.button.setAttribute("aria-label", `Job #${job.id}, ${job.task} in ${job.queue}, ${said}. Show details.`);
  }

  function renderBay(bay, w, kind, jobs, ctx) {
    const { now, feedById, listedAll } = ctx;
    bay.li.dataset.state = kind;
    bay.id.textContent = shortId(w.id);
    bay.id.title = `${w.id} · queues ${w.queues.join(", ")} · lease ${w.lease_seconds} s`;
    bay.host.textContent = `${w.hostname} · pid ${w.pid}`;
    setNodeText(bay.beat, beatText(w, kind, now));

    // A fixed grid: one cell per slot, so the bay never changes size.
    const count = Math.min(Math.max(w.concurrency, 1), SLOTS_MAX);
    if (bay.slots.length !== count) {
      bay.slots = Array.from({ length: count }, (_, i) => bay.slots[i] || null);
      bay.cells.replaceChildren(...Array.from({ length: count }, () => el("li", { class: "slot" })));
      bay.slots.forEach((slot, i) => { if (slot) bay.cells.children[i].append(slot.strip.button); });
    }
    const current = new Map(jobs.map((job) => [`${job.id}:${job.attempts}`, job]));
    const at = Date.now();
    bay.slots.forEach((slot, i) => {
      if (!slot) return;
      if (slot.until === undefined && !current.has(slot.key)) {
        const id = slot.strip.job.id;
        // A long job can drop off the 40-job running list without finishing.
        if (listedAll && !feedById.has(id)) { slot.until = at; slot.fadeAt = at; return; }
        const fromSilent = kind !== "ok";
        const how = outcome(slot.strip.job, feedById, fromSilent);
        if (fromSilent && how === "retry") state.orphans.set(id, { from: shortId(w.id), at });
        endStrip(slot.strip, how, slot.strip.job);
        slot.fadeAt = at + LINGER_MS;
        slot.until = slot.fadeAt + FADE_MS;
      }
      if (slot.until !== undefined && at >= slot.fadeAt && !slot.fading) {
        // Fade out, then free the cell; the timer, not the next render, ends the fade.
        slot.fading = true;
        slot.strip.button.classList.add("gone");
        setTimeout(() => {
          if (bay.slots[i] !== slot) return;
          state.strips.delete(slot.key);
          slot.strip.button.remove();
          bay.slots[i] = null;
        }, FADE_MS);
      }
    });
    for (const [key, job] of current) {
      const existing = bay.slots.find((slot) => slot && slot.key === key);
      if (existing) { existing.strip.job = job; continue; }
      let free = bay.slots.indexOf(null);
      if (free === -1) {
        // Every cell is taken: the strip that ended first gives way.
        free = bay.slots.reduce((best, slot, i) => (slot.until !== undefined && (best === -1 || slot.until < bay.slots[best].until) ? i : best), -1);
        if (free === -1) continue;
        state.strips.delete(bay.slots[free].key);
        bay.slots[free].strip.button.remove();
      }
      const strip = makeStrip(job);
      const orphan = state.orphans.get(job.id);
      if (orphan && orphan.from !== shortId(w.id)) strip.recovered = { from: orphan.from, until: at + RECOVERED_MS };
      if (!state.rejoined && !motion.matches) strip.button.classList.add("entering");
      bay.slots[free] = { key, strip };
      state.strips.set(key, strip);
      bay.cells.children[free].append(strip.button);
    }
    for (const slot of bay.slots) {
      if (!slot || slot.until !== undefined) continue;
      const { strip } = slot;
      const job = strip.job;
      strip.lease = w.lease_seconds || 30;
      const recovered = strip.recovered && strip.recovered.until > at ? strip.recovered.from : null;
      strip.button.classList.toggle("recovered", Boolean(recovered));
      setNodeText(strip.tag, recovered ? `recovered from ${recovered}` : "");
      setNodeText(strip.att, `${job.attempts}/${job.max_attempts}`);
      strip.att.classList.toggle("again", job.attempts > 1);
      strip.button.setAttribute("aria-label", stripLabel(job, now, recovered));
    }

    const held = jobs.length;
    const free = bay.slots.filter((slot) => !slot).length;
    setNodeText(bay.use, kind === "ok"
      ? `${fmt.format(held)} running · ${fmt.format(free)} free`
      : held ? `${held} lease${held === 1 ? "" : "s"} running out, then the reaper takes ${held === 1 ? "it" : "them"} back` : "its jobs have been taken back");
    bay.use.title = bay.use.textContent;
    const hidden = Math.max(0, held - SLOTS_MAX);
    setNodeText(bay.done, `${hidden ? `${fmt.format(hidden)} more running · ` : ""}${fmt.format(w.processed)} done · `);
    setNodeText(bay.failed, `${fmt.format(w.failed)} failed`);
    bay.failed.classList.toggle("failed", w.failed > 0);
  }

  function renderWorkers(data) {
    const now = state.serverAt;
    const list = $("workers");
    const drawerOpen = $("drawer").open;
    const ctx = { now, feedById: new Map(data.feed.map((item) => [item.id, item])), listedAll: data.running.length >= 40 };
    const kinds = new Map(data.workers.map((w) => [w.id, workerState(w, now)]));
    const byWorker = new Map();
    for (const job of data.running) {
      if (!byWorker.has(job.locked_by)) byWorker.set(job.locked_by, []);
      byWorker.get(job.locked_by).push(job);
    }
    const occupied = (id) => state.bays.get(id)?.slots.some(Boolean);
    // A lost worker keeps its bay while it holds jobs (or their strips are still showing).
    const shown = data.workers.filter((w) => kinds.get(w.id) !== "lost" || byWorker.has(w.id) || occupied(w.id));
    const earlier = data.workers.filter((w) => !shown.includes(w));

    const keep = new Set(shown.map((w) => w.id));
    const dropBay = (id, bay) => {
      for (const slot of bay.slots) if (slot) state.strips.delete(slot.key);
      bay.li.remove();
      state.bays.delete(id);
    };
    const focusedStrip = document.activeElement?.classList.contains("strip") ? document.activeElement : null;
    for (const [id, bay] of state.bays) {
      if (!keep.has(id) && !bay.hold) dropBay(id, bay);
    }
    shown.forEach((w, index) => {
      let bay = state.bays.get(w.id);
      if (!bay) { bay = makeBay(); state.bays.set(w.id, bay); }
      const jobs = byWorker.get(w.id) || [];
      if (!(bay.hold || drawerOpen) || !bay.slots.length) renderBay(bay, w, kinds.get(w.id), jobs, ctx);
      else {
        // Held still: the cells stay as they are, but leases keep their real heartbeats.
        const fresh = new Map(jobs.map((job) => [`${job.id}:${job.attempts}`, job]));
        for (const slot of bay.slots) if (slot && slot.until === undefined && fresh.has(slot.key)) slot.strip.job = fresh.get(slot.key);
      }
      if (list.children[index] !== bay.li) list.insertBefore(bay.li, list.children[index] || null);
    });
    list.querySelectorAll(":scope > .empty").forEach((node) => node.remove());
    if (!shown.length) {
      for (const [id, bay] of state.bays) dropBay(id, bay);
      list.replaceChildren(el("li", { class: "empty" }, "No worker has checked in. Start one with ", el("code", {}, "pgqueue worker yourapp.jobs:app"), "."));
    }
    // The focused strip's job ended and its strip went: keep the keyboard in this lane.
    if (focusedStrip && !focusedStrip.isConnected && !drawerOpen) {
      const heading = $("h-workers");
      heading.tabIndex = -1;
      heading.focus({ preventScroll: true });
    }
    // The lane only grows: when a bay goes away the space stays, so nothing below moves.
    list.style.minHeight = "";
    state.baysHeight = Math.max(state.baysHeight, list.offsetHeight);
    list.style.minHeight = `${state.baysHeight}px`;

    const lostLine = $("lost-earlier");
    if (earlier.length) {
      const names = earlier.slice(-3).reverse().map((w) => `${shortId(w.id)} (${ago(w.last_seen_at, now)})`);
      setNodeText(lostLine, `Lost earlier: ${names.join(", ")}${earlier.length > 3 ? `, and ${earlier.length - 3} more` : ""}.`);
    } else {
      setNodeText(lostLine, "");
    }
    for (const [id, orphan] of state.orphans) if (Date.now() - orphan.at > 120000) state.orphans.delete(id);
    updateLeases(serverNow());
  }

  function setNodeText(node, text) {
    if (node.textContent !== text) node.textContent = text;
  }


  /* Leases: drained by the clock, topped up by heartbeats. */

  function updateLeases(now) {
    for (const strip of state.strips.values()) {
      if (strip.ended) continue;
      const left = (Date.parse(strip.job.locked_until) - now) / 1000;
      const level = Math.max(0, Math.min(1, left / strip.lease));
      if (strip.shown === null || level <= strip.shown || motion.matches) strip.shown = level;
      else strip.shown += (level - strip.shown) * 0.12; // a top-up rises over ~400 ms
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

  function frame() {
    if (!document.hidden && state.last && !motion.matches) updateLeases(serverNow());
    requestAnimationFrame(frame);
  }


  // The feed has a fixed number of rows of fixed height; their text changes in place.
  function renderFeed(data) {
    const now = new Date(data.now);
    const feed = data.feed.slice(0, FEED_ITEMS).map((item, i) => ({ ...item, row: i }));
    keyed($("feed"), feed, (item) => item.row, () => el("li", {},
      el("span", { class: "state" }),
      el("span", { class: "what" }, el("span", { class: "line" }, el("span", { class: "task" }), " ", el("span", { class: "detail" })), el("span", { class: "err" })),
      el("span", { class: "when" })),
    ([li], item) => {
      const [stateCell, what, when] = li.children;
      setCell(stateCell, item.status, `state ${item.status}`);
      const detail = item.status === "succeeded" && item.duration !== null ? seconds(item.duration) : `attempt ${item.attempts} of ${item.max_attempts}`;
      setCell(what.querySelector(".task"), `#${item.id} ${item.task}`);
      setCell(what.querySelector(".detail"), `${item.queue} · ${detail}`);
      // A succeeded job can still carry the error of an earlier attempt: show it, but not as a failure.
      const earlier = item.status === "succeeded" || item.status === "running";
      const err = what.querySelector(".err");
      setCell(err, item.error ? (earlier ? `earlier attempt: ${item.error}` : item.error) : " ", `err${earlier ? " earlier" : ""}`);
      err.title = item.error || "";
      setCell(when, ago(item.at, now));
    }, "Jobs appear here as workers start and finish them.");
  }

  function renderPeriodic(data) {
    const now = new Date(data.now);
    keyed($("periodic"), data.periodic, (p) => p.name, (p) => el("tr", {},
      el("td", { class: "mono" }, p.name), el("td", { class: "mono" }), el("td", { class: "mono" }),
      el("td", { class: "queue" }), el("td", { class: "num" }), el("td", { class: "num" })),
    ([tr], p) => {
      const c = tr.cells;
      setCell(c[1], p.cron);
      setCell(c[2], p.task);
      setCell(c[3], p.queue);
      setCell(c[4], until(p.next_run_at, now));
      setCell(c[5], p.last_run_at ? ago(p.last_run_at, now) : "never");
    }, ["No schedules. Add one with ", el("code", {}, '@app.periodic("*/5 * * * *")'), " on a task."]);
  }

  function renderTabs(data) {
    document.querySelectorAll(".tabs button").forEach((button) => {
      const count = data.totals[button.dataset.status] || 0;
      let badge = button.querySelector(".count");
      if (!badge) { badge = el("span", { class: "count" }); button.append(badge); }
      setCell(badge, fmt.format(count));
    });
    if (READ_ONLY) return;
    const status = state.problemStatus;
    const queues = data.queues.filter((q) => q.counts[status] > 0).map((q) => ({ queue: q.queue, count: q.counts[status], status }));
    keyed($("bulk"), queues, (q) => `${q.status}:${q.queue}`, (q) => el("button", {
      type: "button", "data-focus-key": `bulk-${q.queue}`, onclick: (e) => requeueQueue(e.currentTarget, q.queue, q.status),
    }, `Requeue all ${q.status} in `, el("span", { class: "mono" }, q.queue), el("span", { class: "n" })),
    ([button], q) => {
      setCell(button.querySelector(".n"), ` (${fmt.format(q.count)})`);
      button.disabled = false; // a finished request leaves the reused button usable
    }, null);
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
    keyed($("problems"), page.jobs, (job) => `${job.id}:${job.status}`, (job) => el("tr", {},
      el("td", { class: "num" }, jobLink(job.id)),
      el("td", { class: "mono" }, job.task),
      el("td", { class: "queue" }, job.queue),
      el("td", { class: "num" }),
      el("td", {}, el("div", { class: "error-line" })),
      el("td", { class: "num" }),
      READ_ONLY ? null : el("td", { class: "num act" }, el("button", { type: "button", "data-focus-key": `requeue-${job.id}`, onclick: (e) => requeueJob(e.currentTarget, job.id) },
        job.status === "retrying" ? "Run now" : "Requeue"))),
    ([tr], job) => {
      const c = tr.cells;
      setCell(c[3], `${job.attempts} of ${job.max_attempts}`);
      const line = lastLine(job.last_error);
      setCell(c[4].firstChild, line);
      c[4].firstChild.title = line;
      setCell(c[5], job.status === "retrying" ? until(job.run_at, now) : ago(job.finished_at || job.run_at, now));
      const action = tr.querySelector(".act button");
      if (action) action.disabled = false;
    }, `No ${state.problemStatus} jobs.`);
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
    state.serverAt = Date.parse(data.now);
    state.clockOffset = Date.now() - state.serverAt;
    renderVerdict(data);
    renderFigures(data);
    renderQueues(data);
    renderWorkers(data);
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

  // Snapshots arrive every second; the board is drawn at most every RENDER_MS, from the newest.
  function receive(data, via) {
    delete document.body.dataset.stale;
    state.pending = data;
    state.lastAt = new Date();
    setStatus("live", `live, ${via}`);
    if (state.renderTimer) return;
    const wait = Math.max(0, state.renderedAt + RENDER_MS - Date.now());
    state.renderTimer = setTimeout(() => {
      state.renderTimer = null;
      state.renderedAt = Date.now();
      const next = state.pending;
      state.pending = null;
      if (next) render(next);
    }, wait);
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
  let lastWidth = window.innerWidth;
  window.addEventListener("resize", () => {
    // Phones resize the viewport's height while scrolling (the URL bar); only a new width
    // changes the layout.
    if (window.innerWidth === lastWidth) return;
    lastWidth = window.innerWidth;
    clearTimeout(resizeTimer);
    // The layout changed: let the workers lane find its height again.
    resizeTimer = setTimeout(() => { state.baysHeight = 0; if (state.last) renderWorkers(state.last); }, 200);
  });
  document.addEventListener("visibilitychange", () => {
    if (state.paused) return;
    if (document.hidden) stop(); else connect();
  });

  setInterval(watchdog, 1000);
  requestAnimationFrame(frame);
  connect();
})();
