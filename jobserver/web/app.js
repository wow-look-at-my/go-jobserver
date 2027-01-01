// go-jobserver dashboard and standalone job-page controller.
// Focus-aware incremental JSON polling without full-page reloads.

import '/assets/snippets/ui/perf-graph.js';
import { LogViewer } from '/assets/logview.js';
import { CpuHistory, cpuSample, drawSchedulerView, fmtNum } from '/assets/schedview.js';

const POLL_MS = 2000;
const OCCUPANCY_REFRESH_MS = 60000;

function $(id) { return document.getElementById(id); }

function h(tag, attrs, ...kids) {
  const el = document.createElement(tag);
  if (attrs) {
    for (const [k, v] of Object.entries(attrs)) {
      if (v === undefined || v === null || v === false) continue;
      if (v === true) el.setAttribute(k, '');
      else el.setAttribute(k, String(v));
    }
  }
  for (const kid of kids) {
    if (kid !== null && kid !== undefined && kid !== false) el.append(kid);
  }
  return el;
}

function isTabActive() {
  return !document.hidden && (typeof document.hasFocus !== 'function' || document.hasFocus());
}

function shortTime(iso) {
  if (!iso) return '-';
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return '-';
  return d.toTimeString().slice(0, 8);
}

function formatDuration(ms) {
  if (!Number.isFinite(ms) || ms <= 0) return '-';
  if (ms < 1000) return `${Math.round(ms)}ms`;
  const s = ms / 1000;
  if (s < 60) return `${s.toFixed(1)}s`;
  const m = Math.floor(s / 60);
  const rem = Math.round(s % 60);
  if (m < 60) return `${m}m ${rem}s`;
  return `${Math.floor(m / 60)}h ${m % 60}m`;
}

function jobElapsed(j) {
  if (!j.started) return '-';
  const start = Date.parse(j.started);
  if (Number.isNaN(start)) return '-';
  if (!j.finished) return formatDuration(Date.now() - start);
  const end = Date.parse(j.finished);
  if (Number.isNaN(end)) return '-';
  return formatDuration(end - start);
}

function jobCommandText(j) {
  if (j.command && j.command.length) return j.command.join(' ');
  if (j.monitor_key) return `[${j.monitor_key}]`;
  if (j.inbox) return `[${j.inbox}] ${j.name || ''}`.trim();
  return j.name || j.id;
}

function formatBytes(n) {
  if (!n) return '0 B';
  if (n < 1024) return `${n} B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KiB`;
  return `${(n / (1024 * 1024)).toFixed(2)} MiB`;
}

async function apiPost(path, body) {
  const opts = { method: 'POST', headers: {} };
  if (body !== undefined) {
    opts.headers['Content-Type'] = 'application/json';
    opts.body = JSON.stringify(body);
  }
  const res = await fetch(path, opts);
  const text = await res.text();
  let data = null;
  try { data = JSON.parse(text); } catch {}
  if (!res.ok || (data && data.ok === false)) {
    throw new Error((data && data.error) || text.trim() || res.statusText);
  }
  return data;
}

// --- Limits form helpers ---
function editedInput(id) {
  const el = $(id);
  if (!el) return null;
  const v = el.value.trim();
  return v !== '' && v !== el.defaultValue ? v : null;
}

function syncLimitInput(id, value) {
  const el = $(id);
  if (!el) return;
  const next = String(value);
  const focused = document.activeElement === el;
  const dirty = el.value.trim() !== el.defaultValue;
  if (!focused && !dirty) {
    el.defaultValue = next;
    el.value = next;
    el.classList.remove('edited');
  } else {
    el.classList.toggle('edited', el.value.trim() !== el.defaultValue);
  }
}

// --- createPerfStrip strip helper ---
function createPerfStrip(compact) {
  const wrap = h('div', { class: compact ? 'stat-strip' : 'stat-strip stat-column' });
  const make = (label, unit, min) => {
    const g = document.createElement('perf-graph');
    g.setAttribute('label', label);
    g.setAttribute('unit', unit);
    g.setAttribute('history', '180');
    if (min !== null) g.setAttribute('min', String(min));
    if (compact) g.setAttribute('compact', '');
    else g.setAttribute('height', '88');
    wrap.append(g);
    return g;
  };
  const taskCpu = make('task cpu', 'CPU', 0);
  const hostBusy = make('host busy', 'CPU', 0);
  const runnable = make('runnable', '', 0);
  return {
    el: wrap,
    seedOccupancy(buckets) {
      if (!Array.isArray(buckets)) return;
      for (const b of buckets.slice(-90)) {
        if (!compact && b.budget > 0) taskCpu.setAttribute('budget', String(b.budget));
        if (b.cpus > 0) {
          hostBusy.setAttribute('max', String(b.cpus));
          if (!compact) runnable.setAttribute('budget', String(b.cpus));
        }
        taskCpu.push(b.measured_avg || 0);
        if (b.host_samples > 0) {
          hostBusy.push(b.host_busy_avg || 0);
          runnable.push(b.host_runnable_avg || 0);
        }
      }
    },
    push(cpu) {
      if (!cpu) return;
      if (!compact && cpu.budget > 0) taskCpu.setAttribute('budget', String(cpu.budget));
      const hostCpus = cpu.host_cpus || cpu.cpus || 0;
      if (hostCpus > 0) {
        hostBusy.setAttribute('max', String(hostCpus));
        if (!compact) runnable.setAttribute('budget', String(hostCpus));
      }
      taskCpu.push(cpu.measured || 0);
      if (cpu.host_cpus > 0) {
        hostBusy.push(cpu.host_busy || 0);
        runnable.push(cpu.host_runnable || 0);
      }
    },
  };
}

// ============================================================================
// Standalone /job/{id} page
// ============================================================================
function bootJobPage() {
  const jobId = document.body.dataset.jobId;
  const logHost = $('job-log-viewer');
  const viewer = new LogViewer(logHost);
  let initData = null;
  if (document.body.dataset.init) {
    try { initData = JSON.parse(document.body.dataset.init); } catch {}
  }
  viewer.open(jobId, initData);

  let pollPaused = false;
  let terminal = !!(initData && initData.terminal);
  const pollPill = $('poll-pill');
  const pollToggle = $('poll-toggle');
  const refreshBtn = $('refresh-now');

  function updatePollBadge() {
    if (!pollPill) return;
    if (terminal) {
      pollPill.className = 'pill idle';
      pollPill.innerHTML = '<span class="dot"></span>Ended';
      return;
    }
    if (pollPaused) {
      pollPill.className = 'pill paused';
      pollPill.innerHTML = '<span class="dot"></span>Paused';
    } else if (!isTabActive()) {
      pollPill.className = 'pill idle';
      pollPill.innerHTML = '<span class="dot"></span>Idle (unfocused)';
    } else {
      pollPill.className = 'pill live';
      pollPill.innerHTML = '<span class="dot"></span>Live';
    }
  }

  async function refreshJob(force = false) {
    if (!force && (pollPaused || !isTabActive() || terminal)) return;
    try {
      const res = await fetch(`/api/jobs/${encodeURIComponent(jobId)}`, { cache: 'no-store' });
      if (res.ok) {
        const data = await res.json();
        if (data.ok && data.job) {
          const j = data.job;
          const stEl = $('job-state-chip');
          if (stEl) {
            stEl.className = `chip s-${j.state}`;
            stEl.textContent = j.state;
          }
          const isTerm = ['completed', 'cached', 'failed', 'cancelled', 'blocked'].includes(j.state);
          terminal = isTerm;
          const actBtn = $('job-activate');
          const intBtn = $('job-interrupt');
          if (actBtn) actBtn.hidden = j.state !== 'draft';
          if (intBtn) intBtn.hidden = isTerm;
        }
      }
    } catch {}
    await viewer.poll(force);
    updatePollBadge();
  }

  if (pollToggle) {
    pollToggle.addEventListener('click', () => {
      pollPaused = !pollPaused;
      pollToggle.textContent = pollPaused ? 'Resume live' : 'Pause live';
      updatePollBadge();
      if (!pollPaused) refreshJob(true);
    });
  }
  if (refreshBtn) refreshBtn.addEventListener('click', () => refreshJob(true));

  const actBtn = $('job-activate');
  if (actBtn) {
    actBtn.addEventListener('click', async () => {
      try { await apiPost('/api/activate', { id: jobId }); refreshJob(true); } catch (e) { alert(e.message); }
    });
  }
  const intBtn = $('job-interrupt');
  if (intBtn) {
    intBtn.addEventListener('click', async () => {
      try { await apiPost(`/api/interrupt/${encodeURIComponent(jobId)}`); refreshJob(true); } catch (e) { alert(e.message); }
    });
  }

  window.addEventListener('focus', () => { updatePollBadge(); if (!pollPaused && !terminal) refreshJob(false); });
  window.addEventListener('blur', updatePollBadge);
  document.addEventListener('visibilitychange', () => { updatePollBadge(); if (!pollPaused && !terminal && isTabActive()) refreshJob(false); });

  updatePollBadge();
  setInterval(() => refreshJob(false), POLL_MS);
}

// ============================================================================
// Main Dashboard page
// ============================================================================
function bootDashboard() {
  const state = {
    tab: 'tasks',
    search: '',
    filter: 'all',
    selectedId: '',
    pollPaused: false,
    inFlight: false,
    lastSnap: null,
    lastOccupancyAt: 0,
    occupancySeeded: false,
    dagLoaded: false,
    dagFingerprint: '',
  };

  const history = new CpuHistory(30 * 60 * 1000);
  const headerStrip = createPerfStrip(true);
  const schedStrip = createPerfStrip(false);
  const headerGraphsMount = $('header-graphs');
  if (headerGraphsMount) headerGraphsMount.replaceChildren(headerStrip.el);
  const schedGraphsMount = $('sched-graphs');
  if (schedGraphsMount) schedGraphsMount.replaceChildren(schedStrip.el);

  const inspectorLog = new LogViewer($('inspector-log'));

  // Hash routing (#tab=scheduler&job=abc)
  function readHash() {
    const params = new URLSearchParams(location.hash.replace(/^#/, ''));
    const tab = params.get('tab');
    if (tab && ['tasks', 'scheduler', 'graph', 'monitors'].includes(tab)) {
      state.tab = tab;
    }
    const job = params.get('job');
    if (job) state.selectedId = job;
  }

  function writeHash() {
    const params = new URLSearchParams();
    if (state.tab !== 'tasks') params.set('tab', state.tab);
    if (state.selectedId) params.set('job', state.selectedId);
    const s = params.toString();
    const target = s ? '#' + s : location.pathname;
    historyReplace(target);
  }

  function historyReplace(target) {
    try { window.history.replaceState(null, '', target); } catch {}
  }

  function switchTab(tab) {
    state.tab = tab;
    for (const btn of document.querySelectorAll('.tab[data-tab]')) {
      btn.classList.toggle('active', btn.dataset.tab === tab);
    }
    for (const pane of document.querySelectorAll('[data-pane]')) {
      pane.hidden = pane.dataset.pane !== tab;
    }
    writeHash();
    if (state.lastSnap) {
      if (tab === 'scheduler') renderScheduler(state.lastSnap);
      if (tab === 'graph') renderGraph(state.lastSnap);
      if (tab === 'monitors') renderMonitors(state.lastSnap);
    }
  }

  function selectJob(id) {
    state.selectedId = id || '';
    const layout = $('tasks-layout');
    const panel = $('inspector-panel');
    if (!state.selectedId) {
      if (layout) layout.classList.remove('with-inspector');
      if (panel) panel.hidden = true;
      inspectorLog.clear();
      writeHash();
      if (state.lastSnap) renderJobs(state.lastSnap);
      return;
    }
    if (state.tab !== 'tasks') switchTab('tasks');
    if (layout) layout.classList.add('with-inspector');
    if (panel) panel.hidden = false;
    writeHash();
    if (state.lastSnap) {
      renderJobs(state.lastSnap);
      renderInspector(state.lastSnap);
    }
    inspectorLog.open(state.selectedId, null);
  }

  function updatePollUI() {
    const pill = $('poll-pill');
    const btn = $('poll-toggle');
    if (btn) btn.textContent = state.pollPaused ? 'Resume live' : 'Pause live';
    if (!pill) return;
    if (state.pollPaused) {
      pill.className = 'pill paused';
      pill.innerHTML = '<span class="dot"></span>Paused';
    } else if (!isTabActive()) {
      pill.className = 'pill idle';
      pill.innerHTML = '<span class="dot"></span>Idle (unfocused)';
    } else {
      pill.className = 'pill live';
      pill.innerHTML = '<span class="dot"></span>Live';
    }
  }

  function renderHeader(snap) {
    const st = snap.stats;
    const sc = snap.scheduler;
    const mark = $('brand-mark');
    if (mark) mark.classList.toggle('paused', !!st.paused);

    const meta = $('meta-strip');
    if (meta) {
      const capText = sc.max_concurrent ? `max_jobs ${sc.max_concurrent}` : 'max_jobs unlimited';
      const hostText = st.cpu.host_error
        ? 'host load unknown'
        : `host ${fmtNum(st.cpu.host_busy)}/${st.cpu.host_cpus || st.cpu.cpus} CPU`;
      meta.replaceChildren(
        h('span', null, st.dir),
        h('span', null, `pid ${st.pid}`),
        h('span', null, `up ${st.uptime}`),
        h('span', null, `${st.running} running (${capText}) / ${st.total} tasks`),
        h('span', null, `cpu ${fmtNum(st.cpu.measured)}/${fmtNum(st.cpu.budget)} · ${hostText}`),
      );
    }

    const schedBadge = $('sched-state-pill');
    if (schedBadge) {
      schedBadge.className = st.paused ? 'pill paused' : 'pill live';
      schedBadge.innerHTML = `<span class="dot"></span>${st.paused ? 'Paused' : 'Scheduling'}`;
    }
    const overBadge = $('over-budget-pill');
    if (overBadge) overBadge.hidden = !st.cpu.over_budget;

    const hostAlert = $('host-error-alert');
    if (hostAlert) {
      if (st.cpu.host_error) {
        hostAlert.hidden = false;
        hostAlert.textContent = `Configuration error: host CPU load is unknown (${st.cpu.host_error}). go-jobserver cannot see external host load.`;
      } else {
        hostAlert.hidden = true;
      }
    }

    const sum = $('summary-line');
    if (sum) sum.textContent = snap.summary || '';

    syncLimitInput('lim-jobs', sc.max_concurrent);
    syncLimitInput('lim-budget', sc.budget);
    syncLimitInput('lim-cost', sc.default_cost);

    const pauseBtn = $('btn-pause');
    const resumeBtn = $('btn-resume');
    if (pauseBtn) pauseBtn.hidden = !!st.paused;
    if (resumeBtn) resumeBtn.hidden = !st.paused;

    // Tab counts
    const tc = $('count-tasks');
    if (tc) tc.textContent = String((snap.jobs || []).length);
    const mc = $('count-monitors');
    if (mc) mc.textContent = String((snap.monitors || []).length);
    const gc = $('count-graph');
    if (gc) gc.textContent = String((snap.graph?.nodes || []).length);
    const scCount = $('count-scheduler');
    if (scCount) {
      const leases = snap.scheduler_view?.leases || [];
      scCount.textContent = String(leases.length);
    }
  }

  function renderJobs(snap) {
    const jobs = snap.jobs || [];
    const counts = { all: jobs.length, running: 0, active: 0, draft: 0, failed: 0, completed: 0, cached: 0, blocked: 0, cancelled: 0 };
    for (const j of jobs) {
      if (counts[j.state] !== undefined) counts[j.state]++;
    }
    for (const btn of document.querySelectorAll('.filter-pill[data-filter]')) {
      const k = btn.dataset.filter;
      btn.classList.toggle('active', state.filter === k);
      const c = btn.querySelector('.fp-c');
      if (c) c.textContent = String(counts[k] || 0);
    }

    const q = state.search.trim().toLowerCase();
    const filtered = jobs.filter((j) => {
      if (state.filter !== 'all' && j.state !== state.filter) return false;
      if (!q) return true;
      const hay = `${j.id} ${j.name || ''} ${j.inbox || ''} ${jobCommandText(j)} ${j.error || ''} ${(j.waits || []).join(' ')}`.toLowerCase();
      return hay.includes(q);
    });

    const tbody = $('jobs-tbody');
    const empty = $('jobs-empty');
    if (!tbody) return;
    if (filtered.length === 0) {
      tbody.replaceChildren();
      if (empty) {
        empty.hidden = false;
        empty.textContent = jobs.length === 0
          ? 'No tasks yet. Click "+ New task" or run `go-jobserver queue -- sh -c "echo hi"`.'
          : 'No tasks match the current filter.';
      }
      return;
    }
    if (empty) empty.hidden = true;

    const frag = document.createDocumentFragment();
    for (const j of filtered) {
      const tr = h('tr', { class: 'job-row' + (state.selectedId === j.id ? ' selected' : ''), 'data-id': j.id });
      tr.addEventListener('click', (ev) => {
        if (ev.target.closest('button, a')) return;
        selectJob(j.id);
      });

      const idLink = h('a', { href: `/job/${encodeURIComponent(j.id)}`, class: 'mono' }, j.id);
      idLink.addEventListener('click', (ev) => {
        if (ev.metaKey || ev.ctrlKey || ev.shiftKey) return;
        ev.preventDefault();
        selectJob(j.id);
      });

      const cmdDiv = h('div', { class: 'cmd-cell', title: jobCommandText(j) }, jobCommandText(j));
      if (j.error) cmdDiv.append(h('span', { class: 'sub-line err-text', title: j.error }, j.error));
      else if (j.waits && j.waits.length) cmdDiv.append(h('span', { class: 'sub-line', title: j.waits.join('\n') }, j.waits.join(' · ')));
      else if (j.name && j.command && j.command.length) cmdDiv.append(h('span', { class: 'sub-line' }, j.name));

      const actions = h('div', { class: 'row-actions' });
      const logBtn = h('button', { type: 'button', class: 'sm', title: 'Inspect stdout/stderr and metadata' }, 'Logs');
      logBtn.addEventListener('click', () => selectJob(j.id));
      actions.append(logBtn);
      if (j.state === 'draft') {
        const actBtn = h('button', { type: 'button', class: 'sm primary' }, 'Start');
        actBtn.addEventListener('click', async () => {
          try { await apiPost('/api/activate', { id: j.id }); refresh(true); } catch (e) { showBannerErr(e.message); }
        });
        actions.append(actBtn);
      }
      if (!j.terminal) {
        const stopBtn = h('button', { type: 'button', class: 'sm danger' }, 'Stop');
        stopBtn.addEventListener('click', async () => {
          try { await apiPost(`/api/interrupt/${encodeURIComponent(j.id)}`); refresh(true); } catch (e) { showBannerErr(e.message); }
        });
        actions.append(stopBtn);
      }

      tr.append(
        h('td', null, idLink),
        h('td', null, h('span', { class: `chip s-${j.state}` }, j.state)),
        h('td', null, cmdDiv),
        h('td', { class: 'num' }, (j.deps || []).join(' ') || '-'),
        h('td', { class: 'num' }, shortTime(j.started)),
        h('td', { class: 'num' }, jobElapsed(j)),
        h('td', { class: 'num' }, j.terminal && j.exit_code ? h('span', { class: 'err-inline' }, String(j.exit_code)) : (j.log_bytes ? formatBytes(j.log_bytes) : '-')),
        h('td', null, actions),
      );
      frag.append(tr);
    }
    tbody.replaceChildren(frag);
  }

  function renderInspector(snap) {
    if (!state.selectedId) return;
    const j = (snap.jobs || []).find((x) => x.id === state.selectedId);
    if (!j) return;
    $('inspector-id').textContent = j.id;
    const chip = $('inspector-state');
    chip.className = `chip s-${j.state}`;
    chip.textContent = j.state;
    const fullLink = $('inspector-full-link');
    fullLink.href = `/job/${encodeURIComponent(j.id)}`;

    const actBtn = $('inspector-activate');
    const stopBtn = $('inspector-interrupt');
    actBtn.hidden = j.state !== 'draft';
    stopBtn.hidden = !!j.terminal;

    const dl = $('inspector-meta');
    const rows = [];
    const add = (k, v) => {
      if (v === undefined || v === null || v === '') return;
      rows.push(h('dt', null, k), h('dd', null, v));
    };
    add('command', jobCommandText(j));
    if (j.name) add('name', j.name);
    if (j.inbox) add('inbox', j.inbox);
    if (j.dir) add('dir', j.dir);
    if (j.deps && j.deps.length) add('deps', j.deps.join(', '));
    if (j.waits && j.waits.length) add('waiting', j.waits.join('; '));
    if (j.started) add('elapsed', `${jobElapsed(j)} (started ${shortTime(j.started)})`);
    add('attempts', String(j.attempts));
    if (j.terminal) add('exit', String(j.exit_code));
    if (j.error) add('error', h('span', { class: 'err-inline' }, j.error));
    if (j.cache_of) add('reused', j.cache_of);
    if (j.policy_cost) add('cpu cost', fmtNum(j.policy_cost));
    if (j.cpu_seconds) add('cpu used', `${fmtNum(j.cpu_seconds)} s`);
    if (j.mechanisms) add('controls', j.mechanisms);
    if (j.artifacts && j.artifacts.length) {
      add('artifacts', j.artifacts.map((a) => `${a.path} (${formatBytes(a.size)})`).join(', '));
    }
    dl.replaceChildren(...rows);
  }

  function renderScheduler(snap) {
    const mount = $('scheduler-view');
    if (!mount || !snap.scheduler_view) return;
    drawSchedulerView(mount, snap.scheduler_view, history, snap.stats?.controls || [], (id) => selectJob(id));
  }

  async function renderGraph(snap) {
    const mount = $('task-dag');
    const empty = $('graph-empty');
    if (!mount) return;
    const g = snap.graph || { nodes: [], edges: [] };
    if (!g.nodes || g.nodes.length === 0) {
      mount.hidden = true;
      if (empty) empty.hidden = false;
      return;
    }
    mount.hidden = false;
    if (empty) empty.hidden = true;

    if (!state.dagLoaded) {
      state.dagLoaded = true;
      await import('/assets/snippets/ui/dag-view.js');
      mount.styles = {
        completed: { pattern: 'outline', color: '#3fb950' },
        cached: { pattern: 'outline', color: '#a371f7' },
        running: { pattern: 'outline', color: '#58a6ff', active: true },
        active: { pattern: 'hatch', color: '#d29922' },
        draft: { pattern: 'outline', color: '#8b949e', dashed: true, dim: true },
        failed: { pattern: 'stipple', color: '#f85149', emphasis: true },
        blocked: { pattern: 'hatch', color: '#f85149', emphasis: true },
        cancelled: { pattern: 'outline', color: '#8b949e', dim: true },
      };
      mount.addEventListener('nodeclick', (ev) => {
        const node = ev.detail && ev.detail.node;
        if (node && node.id) selectJob(node.id);
      });
    }

    const fp = JSON.stringify(g);
    if (fp === state.dagFingerprint) return;
    state.dagFingerprint = fp;
    const nodes = g.nodes.map((n) => {
      let label = n.label || n.id;
      let sublabel = '';
      const prefix = n.id + ' (';
      if (label.startsWith(prefix) && label.endsWith(')')) {
        label = label.slice(prefix.length, -1);
        sublabel = n.id;
      } else if (label !== n.id) {
        sublabel = n.id;
      }
      return {
        id: n.id,
        label,
        sublabel,
        state: n.state,
        category: n.kind || 'job',
        detail: [n.status || '', ...(n.waiting || []).map((w) => 'waits on ' + w)].filter(Boolean).join('\n'),
      };
    });
    const edges = (g.edges || []).map((e) => ({ from: e.from, to: e.to, label: e.label }));
    mount.setData({ nodes, edges });
  }

  function renderMonitors(snap) {
    const tbody = $('monitors-tbody');
    const empty = $('monitors-empty');
    if (!tbody) return;
    const mons = snap.monitors || [];
    if (mons.length === 0) {
      tbody.replaceChildren();
      if (empty) empty.hidden = false;
      return;
    }
    if (empty) empty.hidden = true;
    const frag = document.createDocumentFragment();
    for (const m of mons) {
      const tr = h('tr', { class: 'job-row' });
      tr.addEventListener('click', () => selectJob(m.id));
      const checks = m.monitor_status ? `${m.monitor_status.checks} checks${m.monitor_status.errors_in_a_row ? ` (${m.monitor_status.errors_in_a_row} err)` : ''}` : '-';
      tr.append(
        h('td', { class: 'mono' }, m.id),
        h('td', null, h('span', { class: `chip s-${m.state}` }, m.state)),
        h('td', null, m.line || m.name || '-'),
        h('td', { class: 'num' }, checks),
        h('td', { class: 'mono' }, (m.waiting_jobs || []).join(' ') || '-'),
      );
      frag.append(tr);
    }
    tbody.replaceChildren(frag);
  }

  function showBannerErr(msg) {
    const el = $('lim-err');
    if (el) el.textContent = msg;
  }

  async function refresh(force = false) {
    if (state.inFlight) return;
    if (!force && (state.pollPaused || !isTabActive())) return;
    state.inFlight = true;
    try {
      const needOcc = !state.occupancySeeded || (Date.now() - state.lastOccupancyAt > OCCUPANCY_REFRESH_MS);
      const url = needOcc ? '/api/dashboard?occupancy=1' : '/api/dashboard';
      const res = await fetch(url, { cache: 'no-store' });
      if (!res.ok) return;
      const snap = await res.json();
      if (!snap.ok) return;
      state.lastSnap = snap;

      if (needOcc && Array.isArray(snap.occupancy)) {
        state.lastOccupancyAt = Date.now();
        if (!state.occupancySeeded) {
          state.occupancySeeded = true;
          history.seedFromOccupancy(snap.occupancy);
          headerStrip.seedOccupancy(snap.occupancy);
          schedStrip.seedOccupancy(snap.occupancy);
        }
      }
      if (snap.scheduler_view) {
        history.push(cpuSample(snap.scheduler_view, Date.now()));
      }
      headerStrip.push(snap.stats?.cpu);
      schedStrip.push(snap.stats?.cpu);

      renderHeader(snap);
      renderJobs(snap);
      if (state.selectedId) {
        renderInspector(snap);
        inspectorLog.poll(force);
      }
      if (state.tab === 'scheduler') renderScheduler(snap);
      if (state.tab === 'graph') renderGraph(snap);
      if (state.tab === 'monitors') renderMonitors(snap);
    } catch {
      // Quietly retry on next focused tick.
    } finally {
      state.inFlight = false;
      updatePollUI();
    }
  }

  // --- Wire controls ---
  for (const btn of document.querySelectorAll('.tab[data-tab]')) {
    btn.addEventListener('click', () => switchTab(btn.dataset.tab));
  }
  for (const btn of document.querySelectorAll('.filter-pill[data-filter]')) {
    btn.addEventListener('click', () => {
      state.filter = btn.dataset.filter;
      if (state.lastSnap) renderJobs(state.lastSnap);
    });
  }
  const searchEl = $('jobs-search');
  if (searchEl) {
    searchEl.addEventListener('input', () => {
      state.search = searchEl.value;
      if (state.lastSnap) renderJobs(state.lastSnap);
    });
  }

  $('poll-toggle')?.addEventListener('click', () => {
    state.pollPaused = !state.pollPaused;
    updatePollUI();
    if (!state.pollPaused) refresh(true);
  });
  $('refresh-now')?.addEventListener('click', () => refresh(true));

  $('btn-pause')?.addEventListener('click', async () => {
    try { await apiPost('/api/pause'); refresh(true); } catch (e) { showBannerErr(e.message); }
  });
  $('btn-resume')?.addEventListener('click', async () => {
    try { await apiPost('/api/resume'); refresh(true); } catch (e) { showBannerErr(e.message); }
  });
  $('btn-interrupt-all')?.addEventListener('click', async () => {
    try { await apiPost('/api/interrupt-all'); refresh(true); } catch (e) { showBannerErr(e.message); }
  });

  // Runtime limits form
  async function postLimits(body) {
    const errEl = $('lim-err');
    if (errEl) errEl.textContent = '';
    try {
      const data = await apiPost('/api/limits', body);
      if (data && data.scheduler) {
        const sc = data.scheduler;
        for (const [id, v] of [['lim-jobs', sc.max_concurrent], ['lim-budget', sc.budget], ['lim-cost', sc.default_cost]]) {
          const el = $(id);
          if (el) { el.defaultValue = String(v); el.value = String(v); el.classList.remove('edited'); }
        }
      }
      refresh(true);
    } catch (e) {
      if (errEl) errEl.textContent = e.message;
    }
  }

  $('limits-form')?.addEventListener('submit', (ev) => {
    ev.preventDefault();
    const errEl = $('lim-err');
    if (errEl) errEl.textContent = '';
    const body = {};
    const jv = editedInput('lim-jobs');
    const bv = editedInput('lim-budget');
    const cv = editedInput('lim-cost');
    if (jv !== null) {
      const n = Number(jv);
      if (!Number.isInteger(n) || n < 0) {
        if (errEl) errEl.textContent = 'jobs must be a non-negative integer';
        return;
      }
      body.max_concurrent = n;
    }
    if (bv !== null) {
      const b = Number(bv);
      if (!Number.isFinite(b) || b < 0) {
        if (errEl) errEl.textContent = 'budget must be a non-negative finite number';
        return;
      }
      body.budget = b;
    }
    if (cv !== null) {
      const c = Number(cv);
      if (!Number.isFinite(c) || c < 0) {
        if (errEl) errEl.textContent = 'cost must be a non-negative finite number';
        return;
      }
      body.default_cost = c;
    }
    if (jv === null && bv === null && cv === null) return;
    postLimits(body);
  });
  $('lim-reset')?.addEventListener('click', () => postLimits({ reset: true }));
  for (const id of ['lim-jobs', 'lim-budget', 'lim-cost']) {
    $(id)?.addEventListener('input', () => {
      const el = $(id);
      if (el) el.classList.toggle('edited', el.value.trim() !== el.defaultValue);
    });
  }

  // Inspector actions
  $('inspector-close')?.addEventListener('click', () => selectJob(''));
  $('inspector-activate')?.addEventListener('click', async () => {
    if (!state.selectedId) return;
    try { await apiPost('/api/activate', { id: state.selectedId }); refresh(true); } catch (e) { showBannerErr(e.message); }
  });
  $('inspector-interrupt')?.addEventListener('click', async () => {
    if (!state.selectedId) return;
    try { await apiPost(`/api/interrupt/${encodeURIComponent(state.selectedId)}`); refresh(true); } catch (e) { showBannerErr(e.message); }
  });

  // New Task modal
  const modal = $('new-task-dialog');
  $('btn-new-task')?.addEventListener('click', () => {
    if (!modal) return;
    $('nt-err').textContent = '';
    modal.showModal();
    $('nt-cmd')?.focus();
  });
  $('nt-cancel')?.addEventListener('click', () => modal?.close());
  $('new-task-form')?.addEventListener('submit', async (ev) => {
    ev.preventDefault();
    const errEl = $('nt-err');
    errEl.textContent = '';
    const cmdText = $('nt-cmd').value.trim();
    if (!cmdText) {
      errEl.textContent = 'Command is required.';
      return;
    }
    const useShell = $('nt-shell').checked;
    const spec = {
      command: useShell ? ['sh', '-c', cmdText] : cmdText.split(/\s+/),
    };
    const name = $('nt-name').value.trim();
    if (name) spec.name = name;
    const dir = $('nt-dir').value.trim();
    if (dir) spec.dir = dir;
    const depsRaw = $('nt-deps').value.trim();
    if (depsRaw) spec.deps = depsRaw.split(/[\s,]+/).filter(Boolean);
    const costRaw = $('nt-cost').value.trim();
    if (costRaw) {
      const c = Number(costRaw);
      if (!Number.isFinite(c) || c < 0) {
        errEl.textContent = 'CPU cost must be a finite non-negative number.';
        return;
      }
      spec.policy = { cost: c };
    }
    if ($('nt-draft').checked) spec.draft = true;
    try {
      const res = await apiPost('/api/jobs', spec);
      $('new-task-form').reset();
      $('nt-shell').checked = true;
      modal.close();
      await refresh(true);
      if (res && res.job && res.job.id) selectJob(res.job.id);
    } catch (e) {
      errEl.textContent = e.message;
    }
  });

  // Focus & visibility listeners: poll ONLY when tab is focused and visible.
  window.addEventListener('focus', () => {
    updatePollUI();
    if (!state.pollPaused) refresh(false);
  });
  window.addEventListener('blur', updatePollUI);
  document.addEventListener('visibilitychange', () => {
    updatePollUI();
    if (!state.pollPaused && isTabActive()) refresh(false);
  });
  window.addEventListener('hashchange', () => {
    readHash();
    switchTab(state.tab);
    if (state.selectedId) selectJob(state.selectedId);
  });

  readHash();
  switchTab(state.tab);
  updatePollUI();
  refresh(true).then(() => {
    if (state.selectedId) selectJob(state.selectedId);
  });
  setInterval(() => refresh(false), POLL_MS);
}

if (document.body.dataset.page === 'job') {
  bootJobPage();
} else {
  bootDashboard();
}
