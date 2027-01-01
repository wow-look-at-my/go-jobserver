// Scheduler Load UI.ts + schedview.ts), adapted for go-jobserver's. SchedulerLoadView and OccupancyBucket history.

import { fitLabelsIn } from '/assets/snippets/ui/fit-label.js';

const SVG_NS = 'http://www.w3.org/2000/svg';
export const CAP_ID = 'cap';
export const CPU_ID = 'cpu';
export const BUBBLE_MIN_CPUS = 0.5;
export const QUEUE_ROWS_SHOWN = 200;

export const groupId = (name) => 'group:' + name;

export function fmtNum(n) {
  if (!Number.isFinite(n)) return '0';
  return Number.isInteger(n) ? String(n) : n.toFixed(2);
}

export function waitTarget(w) {
  if (!w) return '';
  if (w.kind === 'group') return groupId(w.key);
  if (w.kind === 'cpu') return CPU_ID;
  return CAP_ID;
}

export function bandOf(l) {
  if (l.kind === 'group_only') return 'group-only';
  return l.class || l.group || 'default';
}

export function leaseLabel(l) {
  return l.title || l.class || l.id;
}

export function waitReason(l, doc) {
  const w = l.wait;
  if (!w) return 'queued';
  if (w.kind === 'cpu') return `needs ${fmtNum(l.cost)} CPU`;
  if (w.kind === 'group') {
    const g = (doc.groups || []).find((x) => x.name === w.key);
    return g ? `${w.key} full (${g.active}/${g.limit})` : `${w.key} full`;
  }
  return `task cap full (${doc.cap.active}/${doc.cap.limit})`;
}

export function cpuSample(doc, t) {
  const used = {};
  let waitingCost = 0;
  let queued = 0;
  for (const l of doc.leases || []) {
    if (l.kind === 'group_only') continue;
    if (l.holding) {
      if (typeof l.cpus === 'number' && l.cpus > 0) {
        const b = bandOf(l);
        used[b] = (used[b] || 0) + l.cpus;
      }
    } else {
      waitingCost += l.cost || 0;
      queued++;
    }
  }
  return {
    t,
    budget: doc.cpu.budget || 0,
    used,
    projected: doc.cpu.reserved || 0,
    wanted: (doc.cpu.reserved || 0) + waitingCost,
    queued,
  };
}

export const usedTotal = (s) => Object.values(s.used).reduce((a, v) => a + v, 0);

export function bubbleAt(s) {
  const idle = s.budget - usedTotal(s);
  if (idle < BUBBLE_MIN_CPUS) return null;
  return { idle, kind: s.queued > 0 ? 'blocked' : 'empty' };
}

export function bubbleSpans(samples) {
  const out = [];
  for (let i = 0; i + 1 < samples.length; i++) {
    const a = samples[i];
    const b = bubbleAt(a);
    if (!b) continue;
    const t1 = samples[i + 1].t;
    const prev = out[out.length - 1];
    if (prev && prev.t1 === a.t && prev.kind === b.kind) {
      const w0 = prev.t1 - prev.t0;
      const w1 = t1 - a.t;
      prev.idle = (prev.idle * w0 + b.idle * w1) / Math.max(w0 + w1, 1);
      prev.queued = Math.max(prev.queued, a.queued);
      prev.t1 = t1;
      continue;
    }
    out.push({ t0: a.t, t1, idle: b.idle, kind: b.kind, queued: a.queued });
  }
  return out;
}

export function bubbleShare(samples) {
  let empty = 0;
  let blocked = 0;
  let capacity = 0;
  for (let i = 0; i + 1 < samples.length; i++) {
    const dt = (samples[i + 1].t - samples[i].t) / 1000;
    capacity += samples[i].budget * dt;
    const b = bubbleAt(samples[i]);
    if (!b) continue;
    if (b.kind === 'empty') empty += b.idle * dt;
    else blocked += b.idle * dt;
  }
  return { empty, blocked, capacity };
}

export class CpuHistory {
  constructor(spanMs = 30 * 60 * 1000) {
    this.samples = [];
    this.spanMs = spanMs;
  }

  seedFromOccupancy(buckets) {
    if (!Array.isArray(buckets) || buckets.length === 0 || this.samples.length > 0) return;
    const recent = buckets.slice(-60);
    for (const b of recent) {
      const t = Date.parse(b.start);
      if (!Number.isFinite(t)) continue;
      const used = b.measured_avg > 0 ? { tasks: b.measured_avg } : {};
      const queued = Math.round((b.waiting_cpu_avg || 0) + (b.waiting_other_avg || 0));
      this.push({
        t,
        budget: b.budget || 0,
        used,
        projected: b.reserved_avg || 0,
        wanted: b.reserved_avg || 0,
        queued,
      });
    }
  }

  push(s) {
    const last = this.samples[this.samples.length - 1];
    if (last && s.t <= last.t) return;
    this.samples.push(s);
    while (this.samples.length && this.samples[0].t < s.t - this.spanMs) {
      this.samples.shift();
    }
  }
}

export function bandOrder(samples) {
  const total = new Map();
  for (const s of samples) {
    for (const [k, v] of Object.entries(s.used)) {
      total.set(k, (total.get(k) || 0) + v);
    }
  }
  return [...total.keys()].sort((a, b) => total.get(b) - total.get(a) || a.localeCompare(b));
}

export function stackBands(samples, order) {
  const base = samples.map(() => 0);
  return order.map((band) => {
    const lo = base.slice();
    samples.forEach((s, i) => { base[i] += s.used[band] || 0; });
    return { band, lo, hi: base.slice() };
  });
}

export function deviations(doc) {
  return (doc.leases || [])
    .filter((l) => l.holding && l.kind !== 'group_only' && typeof l.cpus === 'number')
    .map((l) => ({ lease: l, delta: l.cpus - l.cost }))
    .sort((a, b) => Math.abs(b.delta) - Math.abs(a.delta) || a.lease.id.localeCompare(b.lease.id));
}

const sinceMs = (s) => {
  const t = Date.parse(s);
  return Number.isNaN(t) ? Infinity : t;
};

export function pressureRows(doc) {
  const oldest = new Map();
  for (const l of doc.leases || []) {
    if (l.holding || !l.wait) continue;
    const k = waitTarget(l.wait);
    const cur = oldest.get(k);
    if (cur === undefined || sinceMs(l.since) < sinceMs(cur)) oldest.set(k, l.since);
  }
  const rows = [
    {
      id: CAP_ID, label: 'Task cap', kind: 'cap', held: doc.cap.active, limit: doc.cap.limit,
      waiting: doc.cap.waiting, oldestWaitSince: oldest.get(CAP_ID) ?? null,
      overridden: !!doc.cap.overridden, declared: doc.cap.default,
    },
    {
      id: CPU_ID, label: 'CPU budget', kind: 'cpu', held: doc.cpu.reserved, limit: doc.cpu.budget,
      measured: doc.cpu.measured, waiting: doc.cpu.waiting, oldestWaitSince: oldest.get(CPU_ID) ?? null,
      overridden: !!doc.cpu.overridden, declared: doc.cpu.declared,
    },
  ];
  const groups = [...(doc.groups || [])].sort((a, b) => a.name.localeCompare(b.name));
  for (const g of groups) {
    rows.push({
      id: groupId(g.name), label: g.name, kind: 'group', held: g.active, limit: g.limit,
      waiting: g.waiting, oldestWaitSince: oldest.get(groupId(g.name)) ?? null,
      overridden: !!g.overridden, declared: g.declared,
    });
  }
  return rows;
}

export function slotBars(doc) {
  const count = (ls) => {
    const m = new Map();
    for (const l of ls) m.set(bandOf(l), (m.get(bandOf(l)) || 0) + 1);
    return [...m].sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0])).map(([band, n]) => ({ band, n }));
  };
  const leases = doc.leases || [];
  const bars = [];
  const idle = [];
  for (const r of pressureRows(doc)) {
    if (r.kind === 'cpu') continue;
    const mine = r.kind === 'cap'
      ? leases.filter((l) => l.kind !== 'group_only')
      : leases.filter((l) => groupId(l.group || '') === r.id);
    const held = mine.filter((l) => l.holding);
    const waiting = r.kind === 'cap'
      ? mine.filter((l) => !l.holding && l.wait && waitTarget(l.wait) === CAP_ID)
      : mine.filter((l) => !l.holding);
    if (r.kind === 'group' && held.length === 0 && waiting.length === 0) {
      idle.push(r);
      continue;
    }
    bars.push({
      id: r.id, label: r.label, limit: r.limit, held: count(held), waiting: count(waiting),
      overridden: r.overridden, declared: r.declared,
    });
  }
  return { bars, idle };
}

function keyValues(l, keys) {
  return keys.map((k) => (l.priority && l.priority[k.name] !== undefined ? l.priority[k.name] : k.default));
}

export function queueRows(doc) {
  const keys = doc.priority_keys || [];
  const waiting = (doc.leases || []).filter((l) => !l.holding);
  const vals = new Map(waiting.map((l) => [l.id, keyValues(l, keys)]));
  waiting.sort((a, b) => {
    const va = vals.get(a.id);
    const vb = vals.get(b.id);
    for (let i = 0; i < va.length; i++) if (va[i] !== vb[i]) return va[i] - vb[i];
    return sinceMs(a.since) - sinceMs(b.since) || a.id.localeCompare(b.id);
  });
  return waiting.map((lease, i) => ({ rank: i + 1, lease, waitsOn: lease.wait ? waitTarget(lease.wait) : '' }));
}

export function holderRows(doc) {
  return (doc.leases || [])
    .filter((l) => l.holding)
    .sort((a, b) => sinceMs(a.since) - sinceMs(b.since) || a.id.localeCompare(b.id));
}

export function priorityLines(lease, keys) {
  return keys.map((k) => {
    const v = lease.priority && lease.priority[k.name] !== undefined ? lease.priority[k.name] : k.default;
    return `${k.name} ${fmtNum(v)}${v === k.default ? ' (default)' : ''}`;
  });
}

export function priorityCell(lease, keys) {
  if (!keys || keys.length === 0) return '';
  const set = keys.find((k) => ((lease.priority && lease.priority[k.name]) ?? k.default) !== k.default) || keys[0];
  return fmtNum((lease.priority && lease.priority[set.name]) ?? set.default);
}

// --- DOM / SVG rendering ---

function h(tag, attrs, ...kids) {
  const e = document.createElement(tag);
  if (attrs) for (const [k, v] of Object.entries(attrs)) if (v !== undefined) e.setAttribute(k, String(v));
  for (const k of kids) if (k !== null && k !== undefined) e.append(k);
  return e;
}

function sv(tag, attrs, ...kids) {
  const e = document.createElementNS(SVG_NS, tag);
  if (attrs) for (const [k, v] of Object.entries(attrs)) if (v !== undefined) e.setAttribute(k, String(v));
  for (const k of kids) e.append(k);
  return e;
}

const PALETTE = [205, 32, 162, 190, 350, 48, 130, 22, 175, 220];
const bandHue = new Map();

export function bandColor(band, alpha = 1) {
  if (band === 'group-only') return `hsla(215, 14%, 58%, ${alpha})`;
  let hue = bandHue.get(band);
  if (hue === undefined) {
    const n = bandHue.size;
    hue = (PALETTE[n % PALETTE.length] + Math.floor(n / PALETTE.length) * 19) % 360;
    bandHue.set(band, hue);
  }
  return `hsla(${hue}, 65%, 56%, ${alpha})`;
}

const ago = (since) => {
  const sec = Math.max(0, (Date.now() - Date.parse(since)) / 1000);
  if (!Number.isFinite(sec)) return '-';
  if (sec < 60) return `${Math.round(sec)}s`;
  if (sec < 3600) return `${Math.floor(sec / 60)}m`;
  return `${Math.floor(sec / 3600)}h ${Math.floor((sec % 3600) / 60)}m`;
};

const dur = (ms) => {
  const sec = Math.round(ms / 1000);
  return sec < 60 ? `${sec}s` : `${Math.floor(sec / 60)}m ${sec % 60}s`;
};

const pct = (part, whole) => `${whole > 0 ? Math.round((part / whole) * 100) : 0}%`;

const shortLabel = (l) => {
  const full = leaseLabel(l);
  return h('span', { class: 'sv-fit', 'data-fit-label': full }, full);
};

function headline(doc) {
  const used = doc.cpu.measured || 0;
  const diff = used - (doc.cpu.reserved || 0);
  const wantMore = (doc.leases || [])
    .filter((l) => !l.holding && l.kind !== 'group_only')
    .reduce((a, l) => a + (l.cost || 0), 0);
  const over = (doc.cpu.reserved || 0) + wantMore - (doc.cpu.budget || 0);
  const cpus = doc.cpu.host_cpus || 0;
  const host = cpus > 0
    ? `Host: ${fmtNum(Math.round((doc.cpu.host_busy || 0) * 100) / 100)} of ${cpus} CPUs busy, ${doc.cpu.host_runnable || 0} tasks want a CPU`
    : `Host load unknown${doc.cpu.host_error ? `: ${doc.cpu.host_error}` : ''}`;
  return h('div', { class: 'sv-head' },
    h('div', { class: 'sv-big' + (cpus > 0 ? '' : ' sv-bad') }, host),
    h('div', { class: 'sv-sub' },
      `Tasks use ${fmtNum(used)} of the ${fmtNum(doc.cpu.budget || 0)}-CPU budget · `,
      h('span', { class: diff > 0 ? 'sv-over' : 'sv-under' }, `${fmtNum(Math.abs(diff))} ${diff > 0 ? 'more' : 'less'} than projected`),
      ` · admitted at ${fmtNum(doc.cpu.reserved || 0)}`,
      wantMore > 0
        ? h('span', { class: over > 0 ? 'sv-bad' : '' }, ` · waiting tasks want ${fmtNum(wantMore)} more${over > 0 ? `, ${fmtNum(over)} past the budget` : ''}`)
        : null),
  );
}

function bubbleTitle(sp) {
  const why = sp.kind === 'empty' ? 'nothing was queued' : `${sp.queued} queued task${sp.queued === 1 ? '' : 's'} could not start`;
  return `${fmtNum(Math.round(sp.idle * 10) / 10)} CPUs idle for ${dur(sp.t1 - sp.t0)}: ${why}`;
}

function cpuChart(history, width) {
  const W = Math.max(360, width);
  const H = 244;
  const pad = { l: 38, r: 108, t: 16, b: 44 };
  const samples = history.samples;
  const svg = sv('svg', { class: 'sv-chart', width: W, height: H, viewBox: `0 0 ${W} ${H}` });
  if (samples.length === 0) return svg;
  const order = bandOrder(samples);
  const bands = stackBands(samples, order);
  const top = Math.max(
    ...samples.map((x) => Math.max(x.budget, x.wanted, x.projected)),
    ...samples.map((_, i) => (bands.length ? bands[bands.length - 1].hi[i] : 0)),
  ) * 1.1 || 1;
  const t0 = samples[0].t;
  const t1 = Math.max(samples[samples.length - 1].t, t0 + 1);
  const x = (t) => pad.l + ((t - t0) / (t1 - t0)) * (W - pad.l - pad.r);
  const y = (v) => pad.t + (1 - v / top) * (H - pad.t - pad.b);
  const line = (vals) => vals.map((v, i) => `${i ? 'L' : 'M'}${x(samples[i].t).toFixed(1)},${y(v).toFixed(1)}`).join('');

  svg.append(sv('defs', {}, sv('pattern', {
    id: 'sv-hatch', width: 6, height: 6, patternUnits: 'userSpaceOnUse', patternTransform: 'rotate(45)',
  }, sv('rect', { width: 2, height: 6, fill: 'var(--danger)', opacity: 0.5 }))));

  for (const g of [0, 0.25, 0.5, 0.75, 1]) {
    const v = top * g;
    svg.append(sv('line', { x1: pad.l, x2: W - pad.r, y1: y(v), y2: y(v), class: 'sv-grid' }));
    svg.append(sv('text', { x: pad.l - 5, y: y(v) + 3, class: 'sv-axis', 'text-anchor': 'end' }, fmtNum(Math.round(v * 10) / 10)));
  }

  const budget = samples.map((x0) => x0.budget);
  const wanted = samples.map((x0) => x0.wanted);
  if (wanted.some((v, i) => v > budget[i])) {
    const upper = wanted.map((v, i) => Math.max(v, budget[i]));
    const d = line(upper) + samples.slice().reverse().map((x0) => `L${x(x0.t).toFixed(1)},${y(x0.budget).toFixed(1)}`).join('') + 'Z';
    svg.append(sv('path', { d, fill: 'url(#sv-hatch)', class: 'sv-overflow' }));
  }

  for (const b of bands) {
    const d = line(b.hi) + b.lo.map((v, i) => [samples[i].t, v]).reverse().map(([t, v]) => `L${x(t).toFixed(1)},${y(v).toFixed(1)}`).join('') + 'Z';
    svg.append(sv('path', { d, fill: bandColor(b.band, 0.5), stroke: bandColor(b.band), 'stroke-width': 1 }, sv('title', {}, b.band)));
  }

  const total = bands.length ? bands[bands.length - 1].hi : samples.map(() => 0);
  for (let i = 0; i + 1 < samples.length; i++) {
    const b = bubbleAt(samples[i]);
    if (!b) continue;
    const j = i + 1;
    const top0 = Math.max(total[i], budget[i]);
    const top1 = Math.max(total[j], budget[j]);
    const d = `M${x(samples[i].t).toFixed(1)},${y(total[i]).toFixed(1)}L${x(samples[j].t).toFixed(1)},${y(Math.min(total[j], top1)).toFixed(1)}`
      + `L${x(samples[j].t).toFixed(1)},${y(top1).toFixed(1)}L${x(samples[i].t).toFixed(1)},${y(top0).toFixed(1)}Z`;
    svg.append(sv('path', { d, class: 'sv-bubble sv-bubble-' + b.kind }));
  }

  const stripY = H - pad.b + 8;
  const stripH = 14;
  svg.append(sv('rect', { x: pad.l, y: stripY, width: W - pad.l - pad.r, height: stripH, class: 'sv-strip' }));
  for (const sp of bubbleSpans(samples)) {
    const frac = Math.min(1, sp.idle / Math.max(samples[0].budget, 1));
    const hh = Math.max(2, frac * stripH);
    svg.append(sv('rect', {
      x: x(sp.t0), y: stripY + stripH - hh, width: Math.max(1, x(sp.t1) - x(sp.t0)), height: hh,
      class: 'sv-bubble-bar sv-bubble-' + sp.kind,
    }, sv('title', {}, bubbleTitle(sp))));
  }
  svg.append(sv('text', { x: W - pad.r + 6, y: stripY + stripH - 2, class: 'sv-label' }, 'idle CPU'));

  if (samples.length > 1) {
    svg.append(sv('path', { d: line(budget), class: 'sv-budget' }));
    svg.append(sv('path', { d: line(samples.map((x0) => x0.projected)), class: 'sv-projected' }));
    svg.append(sv('path', { d: line(wanted), class: 'sv-wanted' }));
    svg.append(sv('path', { d: line(total), class: 'sv-used' }));
  }
  const last = samples.length - 1;
  svg.append(sv('circle', { cx: x(samples[last].t), cy: y(total[last]), r: 4, class: 'sv-dot' }));

  const labels = [
    { v: budget[last], text: `budget ${fmtNum(budget[last])}`, cls: 'sv-l-budget' },
    { v: samples[last].projected, text: `projected ${fmtNum(samples[last].projected)}`, cls: 'sv-l-projected' },
    { v: wanted[last], text: `wanted ${fmtNum(wanted[last])}`, cls: 'sv-l-wanted' },
    { v: total[last], text: `using ${fmtNum(total[last])}`, cls: 'sv-l-used' },
  ].sort((a, b) => b.v - a.v);
  const minY = pad.t + 10;
  const maxY = H - pad.b + 2;
  const gap = 12;
  const ys = [];
  for (const l of labels) {
    const prev = ys.length ? ys[ys.length - 1] + gap : minY;
    ys.push(Math.max(y(l.v) + 3, prev));
  }
  if (ys.length && ys[ys.length - 1] > maxY) {
    ys[ys.length - 1] = maxY;
    for (let i = ys.length - 2; i >= 0; i--) {
      if (ys[i] > ys[i + 1] - gap) ys[i] = ys[i + 1] - gap;
    }
    if (ys[0] < minY) {
      const shift = minY - ys[0];
      for (let i = 0; i < ys.length; i++) ys[i] += shift;
    }
  }
  labels.forEach((l, i) => svg.append(sv('text', { x: W - pad.r + 6, y: ys[i], class: 'sv-label ' + l.cls }, l.text)));

  const spanMin = (t1 - t0) / 60000;
  const spanText = spanMin >= 1 ? `−${Math.round(spanMin)} min` : `−${Math.round(spanMin * 60)}s`;
  svg.append(sv('text', { x: pad.l, y: H - 4, class: 'sv-axis' }, samples.length > 1 ? spanText : 'starting...'));
  svg.append(sv('text', { x: W - pad.r, y: H - 4, class: 'sv-axis', 'text-anchor': 'end' }, 'now'));
  return svg;
}

function legend(history) {
  const lastUsed = history.samples[history.samples.length - 1]?.used || {};
  const share = bubbleShare(history.samples);
  return h('div', { class: 'sv-legend' },
    ...bandOrder(history.samples).map((b) =>
      h('span', { class: 'sv-key' }, h('i', { style: `background:${bandColor(b)}` }), `${b} ${fmtNum(lastUsed[b] || 0)}`)),
    h('span', { class: 'sv-key', title: 'Budget that sat idle while tasks were queued: a limit other than CPU held them back' },
      h('i', { class: 'sv-bubble-blocked' }), `idle while tasks waited ${pct(share.blocked, share.capacity)}`),
    h('span', { class: 'sv-key', title: 'Budget that sat idle with nothing queued' },
      h('i', { class: 'sv-bubble-empty' }), `idle, nothing to run ${pct(share.empty, share.capacity)}`));
}

function taskLink(lease, onTask) {
  const name = h('a', { href: `/job/${encodeURIComponent(lease.id)}`, class: 'sv-task', title: lease.title || lease.id },
    h('i', { style: `background:${bandColor(bandOf(lease))}` }), shortLabel(lease));
  name.addEventListener('click', (e) => { e.preventDefault(); onTask(lease.id); });
  return name;
}

function priorityTag(lease, doc) {
  const keys = doc.priority_keys || [];
  return h('span', { class: 'sv-dim sv-num', title: priorityLines(lease, keys).join('\n') }, priorityCell(lease, keys));
}

function deviationList(doc, onTask) {
  const devs = deviations(doc);
  const box = h('div', { class: 'sv-panel' }, h('h3', null, 'Use vs projection'));
  if (devs.length === 0) {
    box.append(h('div', { class: 'sv-empty' }, 'No running task has a CPU sample yet.'));
    return box;
  }
  const scale = Math.max(...devs.map((d) => Math.abs(d.delta)), 0.01);
  for (const d of devs) {
    const w = (Math.abs(d.delta) / scale) * 50;
    const bar = h('div', { class: 'sv-dev' },
      h('div', { class: 'sv-dev-mid' }),
      h('div', {
        class: 'sv-dev-fill ' + (d.delta > 0 ? 'sv-over-bg' : 'sv-under-bg'),
        style: d.delta > 0 ? `left:50%;width:${w}%` : `right:50%;width:${w}%`,
      }));
    box.append(h('div', { class: 'sv-row' },
      taskLink(d.lease, onTask),
      h('span', { class: 'sv-num' }, `${fmtNum(d.lease.cpus)} / ${fmtNum(d.lease.cost)}`),
      h('span', { class: 'sv-num ' + (d.delta > 0 ? 'sv-over' : 'sv-under') }, `${d.delta > 0 ? '+' : '−'}${fmtNum(Math.abs(d.delta))}`),
      bar));
  }
  return box;
}

function slotBar(b) {
  const held = b.held.reduce((a, x) => a + x.n, 0);
  const waiting = b.waiting.reduce((a, x) => a + x.n, 0);
  const limitLabel = b.limit > 0 ? String(b.limit) : '∞';
  const scale = Math.max(b.limit || 0, held + waiting, 1);
  const track = h('div', { class: 'sv-track' });
  for (const x of b.held) {
    track.append(h('div', {
      class: 'sv-seg', title: `${x.band}: ${x.n} holding`,
      style: `width:${(x.n / scale) * 100}%;background:${bandColor(x.band)}`,
    }));
  }
  for (const x of b.waiting) {
    track.append(h('div', {
      class: 'sv-seg sv-wait', title: `${x.band}: ${x.n} waiting`,
      style: `width:${(x.n / scale) * 100}%;border-color:${bandColor(x.band)}`,
    }));
  }
  if (b.limit > 0) {
    track.append(h('div', { class: 'sv-limit', style: `left:${(b.limit / scale) * 100}%`, title: `limit ${b.limit}` }));
  }
  const full = b.limit > 0 && held >= b.limit && waiting > 0;
  return h('div', { class: 'sv-row' },
    h('span', { class: 'sv-name' }, b.id === CAP_ID ? 'Task cap' : b.label,
      b.overridden ? h('span', { class: 'sv-dim' }, b.declared !== undefined ? ` (override, def ${b.declared})` : ' (override)') : null),
    h('span', { class: 'sv-num' + (full ? ' sv-bad' : '') }, `${held}/${limitLabel}${waiting ? ` +${waiting} waiting` : ''}`),
    track);
}

function slotPanel(doc) {
  const { bars, idle } = slotBars(doc);
  const box = h('div', { class: 'sv-panel' }, h('h3', null, 'Slots'), ...bars.map(slotBar));
  if (idle.length) {
    box.append(h('div', { class: 'sv-dim sv-idle' }, 'Idle groups: ' + idle.map((r) => `${r.label} 0/${r.limit}`).join(' · ')));
  }
  return box;
}

function runningPanel(doc, onTask) {
  const rows = holderRows(doc);
  const box = h('div', { class: 'sv-panel' }, h('h3', null, `Running leases · ${rows.length}`));
  if (rows.length === 0) box.append(h('div', { class: 'sv-empty' }, 'Nothing holds a slot.'));
  for (const l of rows) {
    box.append(h('div', { class: 'sv-row sv-qrow' },
      taskLink(l, onTask),
      priorityTag(l, doc),
      h('span', { class: 'sv-dim' }, l.group || (typeof l.cpus === 'number' ? `${fmtNum(l.cpus)} CPU` : `cost ${fmtNum(l.cost)}`)),
      h('span', { class: 'sv-dim sv-num' }, ago(l.since))));
  }
  return box;
}

function queuePanel(doc, onTask) {
  const rows = queueRows(doc);
  const box = h('div', { class: 'sv-panel' }, h('h3', null, `Queued leases · ${rows.length}`));
  if (rows.length === 0) box.append(h('div', { class: 'sv-empty' }, 'Nothing is queued.'));
  const shown = rows.slice(0, QUEUE_ROWS_SHOWN);
  const hidden = Math.max(0, rows.length - shown.length);
  for (const r of shown) {
    box.append(h('div', { class: 'sv-row sv-qrow' },
      taskLink(r.lease, onTask),
      priorityTag(r.lease, doc),
      h('span', { class: 'sv-why', title: r.lease.wait?.reason || '' }, waitReason(r.lease, doc)),
      h('span', { class: 'sv-dim sv-num' }, ago(r.lease.since))));
  }
  if (hidden > 0) box.append(h('div', { class: 'sv-empty' }, `${hidden} more queued leases are not drawn.`));
  return box;
}

function classesPanel(doc) {
  const classes = doc.classes || [];
  if (classes.length === 0) return null;
  const tbl = h('table', null,
    h('thead', null, h('tr', null,
      h('th', null, 'Class'), h('th', null, 'Avg Cost'), h('th', null, 'Peak'), h('th', null, 'Runs'), h('th', null, 'Revoked'), h('th', null, 'CPU-s'))),
    h('tbody', null, ...classes.map((c) => h('tr', null,
      h('td', { class: 'mono' }, c.class),
      h('td', { class: 'num' }, fmtNum(c.cost)),
      h('td', { class: 'num' }, fmtNum(c.peak)),
      h('td', { class: 'num' }, String(c.runs)),
      h('td', { class: 'num' }, String(c.revoked)),
      h('td', { class: 'num' }, fmtNum(c.cpu_seconds))))));
  return h('div', { class: 'sv-panel', style: 'margin-top:1rem' }, h('h3', null, 'Measured class cost history'), h('div', { class: 'table-wrap' }, tbl));
}

function controlsPanel(controls, onTask) {
  if (!controls || controls.length === 0) return null;
  const tbl = h('table', null,
    h('thead', null, h('tr', null,
      h('th', null, 'Job'), h('th', null, 'Mechanism'), h('th', null, 'PID'), h('th', null, 'Process'), h('th', null, 'Outcome'), h('th', null, 'Detail'))),
    h('tbody', null, ...controls.map((c) => {
      const link = h('a', { href: `/job/${encodeURIComponent(c.job)}`, class: 'mono' }, c.job);
      link.addEventListener('click', (e) => { e.preventDefault(); onTask(c.job); });
      return h('tr', null,
        h('td', null, link),
        h('td', { class: 'mono' }, c.mechanism),
        h('td', { class: 'num' }, String(c.pid || '-')),
        h('td', { class: 'sv-dim' }, c.name || '-'),
        h('td', null, c.outcome),
        h('td', { class: 'sv-dim' }, c.detail || ''));
    })));
  return h('div', { class: 'sv-panel', style: 'margin-top:1rem' }, h('h3', null, 'Process controls in effect'), h('div', { class: 'table-wrap' }, tbl));
}

export function drawSchedulerView(root, doc, history, controls, onTask) {
  const width = Math.max(400, (root.clientWidth || 900) - 36);
  const chartCard = h('div', { class: 'sv-card' },
    headline(doc),
    cpuChart(history, width),
    legend(history));
  const nodes = [
    chartCard,
    h('div', { class: 'sv-cols' }, deviationList(doc, onTask), slotPanel(doc)),
    h('div', { class: 'sv-cols' }, runningPanel(doc, onTask), queuePanel(doc, onTask)),
  ];
  const cls = classesPanel(doc);
  if (cls) nodes.push(cls);
  const ctl = controlsPanel(controls, onTask);
  if (ctl) nodes.push(ctl);
  root.replaceChildren(...nodes);
  try { fitLabelsIn(root); } catch {}
}
