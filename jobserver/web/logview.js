// Live color-coded stdout/stderr log viewer with filtering, syntax highlighting, and incremental tailing.

const ISO = String.raw`\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?`;
const LEVELS = {
  fatal: 'error', panic: 'error', crit: 'error', critical: 'error', error: 'error', err: 'error',
  warn: 'warn', warning: 'warn', info: 'info', notice: 'info', debug: 'debug', trace: 'debug', verbose: 'debug',
};

const HL_RE = new RegExp(
  [
    String.raw`(?<link>https?://[^\s<>"']+[^\s<>"'.,;:!?)\]}])`,
    String.raw`(?<ts>${ISO})`,
    String.raw`(?<str>"(?:[^"\\\n]|\\.)*"|'[^'\n]*')`,
    String.raw`(?<id>\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b|\b[0-9a-f]{12,}\b)`,
    String.raw`(?<key>\b[A-Za-z_][\w.-]*(?==))`,
    String.raw`(?<lvl>\b(?:FATAL|PANIC|CRIT(?:ICAL)?|ERROR|ERR|WARN(?:ING)?|INFO|NOTICE|DEBUG|TRACE|VERBOSE)\b)`,
    String.raw`(?<bad>\b(?:[Ff]ailed|FAILED|[Ff]ailure|[Rr]efused|[Dd]enied|[Tt]imed out|[Tt]imeout|[Ee]xited [1-9]\d*|[Ee]rror)\b)`,
    String.raw`(?<good>\b(?:[Ss]ucceeded|[Ss]uccess|[Cc]ompleted|[Pp]assed|[Cc]onnected)\b)`,
    String.raw`(?<path>(?<![\w./-])/(?:[\w.@+-]+/)+[\w.@+-]*)`,
    String.raw`(?<num>\b\d+(?:\.\d+)?(?:ms|µs|ns|s|m|h|KiB|MiB|GiB|KB|MB|GB|%)?\b)`,
  ].join('|'),
  'g',
);

export function compileLogFilter(query) {
  const q = (query || '').trim();
  if (!q) return { active: false, error: '', test: () => true };
  const re = q.match(/^\/(.+)\/$/);
  if (re) {
    try {
      const rx = new RegExp(re[1], 'i');
      return { active: true, error: '', test: (line) => rx.test(line.text) };
    } catch (e) {
      return { active: true, error: e.message, test: () => false };
    }
  }
  const want = [];
  const not = [];
  for (const w of q.toLowerCase().split(/\s+/)) {
    if (w.length > 1 && w.startsWith('-')) not.push(w.slice(1));
    else want.push(w);
  }
  return {
    active: true,
    error: '',
    test: (line) => {
      const t = line.text.toLowerCase();
      return want.every((w) => t.includes(w)) && !not.some((w) => t.includes(w));
    },
  };
}

function appendHighlighted(parent, text) {
  let last = 0;
  HL_RE.lastIndex = 0;
  let m;
  while ((m = HL_RE.exec(text)) !== null) {
    if (m[0] === '') {
      HL_RE.lastIndex++;
      continue;
    }
    if (m.index > last) parent.append(document.createTextNode(text.slice(last, m.index)));
    const g = m.groups || {};
    let kind = '';
    if (g.link) kind = 'link';
    else if (g.ts) kind = 'ts';
    else if (g.str) kind = 'str';
    else if (g.id) kind = 'id';
    else if (g.key) kind = 'key';
    else if (g.lvl) kind = LEVELS[g.lvl.toLowerCase()] || '';
    else if (g.bad) kind = 'bad';
    else if (g.good) kind = 'good';
    else if (g.path) kind = 'path';
    else if (g.num) kind = 'num';
    if (kind === 'link') {
      const a = document.createElement('a');
      a.href = m[0];
      a.target = '_blank';
      a.rel = 'noopener noreferrer';
      a.textContent = m[0];
      parent.append(a);
    } else if (kind) {
      const span = document.createElement('span');
      span.className = 'hl-' + kind;
      span.textContent = m[0];
      parent.append(span);
    } else {
      parent.append(document.createTextNode(m[0]));
    }
    last = m.index + m[0].length;
  }
  if (last < text.length) parent.append(document.createTextNode(text.slice(last)));
}

function formatBytes(n) {
  if (n < 1024) return `${n} B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KiB`;
  return `${(n / (1024 * 1024)).toFixed(2)} MiB`;
}

export class LogViewer {
  constructor(root) {
    this.root = root;
    this.jobId = '';
    this.streamFilter = 'all';
    this.query = '';
    this.follow = true;
    this.wrap = true;
    this.lines = []; // { stream: 'stdout'|'stderr', text: string, complete: boolean }
    this.offset = 0;
    this.totalBytes = 0;
    this.terminal = false;
    this.inFlight = false;
    this.generation = 0;
    this.renderShell();
  }

  renderShell() {
    this.root.className = 'log-panel';
    this.root.innerHTML = `
      <div class="log-toolbar">
        <div class="segmented" role="group" aria-label="Stream filter">
          <button type="button" data-stream="all" class="active">All</button>
          <button type="button" data-stream="stdout">stdout</button>
          <button type="button" data-stream="stderr">stderr<span class="stderr-count" data-role="stderr-count">0</span></button>
        </div>
        <input type="search" class="log-search" data-role="search" placeholder="Filter (word, -not, /re/)..." autocomplete="off">
        <label class="log-check"><input type="checkbox" data-role="follow" checked> Follow</label>
        <label class="log-check"><input type="checkbox" data-role="wrap" checked> Wrap</label>
        <span class="spacer"></span>
        <button type="button" class="sm" data-role="copy">Copy</button>
        <a class="btn sm" data-role="raw" target="_blank" rel="noopener">Raw</a>
      </div>
      <div class="log-output" data-role="out"></div>
      <div class="log-foot">
        <span data-role="stats">0 lines</span>
        <span data-role="status"></span>
      </div>
    `;

    this.outEl = this.root.querySelector('[data-role="out"]');
    this.statsEl = this.root.querySelector('[data-role="stats"]');
    this.statusEl = this.root.querySelector('[data-role="status"]');
    this.stderrCountEl = this.root.querySelector('[data-role="stderr-count"]');
    this.searchEl = this.root.querySelector('[data-role="search"]');
    this.followEl = this.root.querySelector('[data-role="follow"]');
    this.wrapEl = this.root.querySelector('[data-role="wrap"]');
    this.copyBtn = this.root.querySelector('[data-role="copy"]');
    this.rawLink = this.root.querySelector('[data-role="raw"]');
    this.streamBtns = [...this.root.querySelectorAll('[data-stream]')];

    for (const btn of this.streamBtns) {
      btn.addEventListener('click', () => {
        this.streamFilter = btn.dataset.stream;
        for (const b of this.streamBtns) b.classList.toggle('active', b === btn);
        this.rerenderAll();
      });
    }

    this.searchEl.addEventListener('input', () => {
      this.query = this.searchEl.value;
      this.rerenderAll();
    });

    this.followEl.addEventListener('change', () => {
      this.follow = this.followEl.checked;
      if (this.follow) this.scrollToBottom();
    });

    this.wrapEl.addEventListener('change', () => {
      this.wrap = this.wrapEl.checked;
      this.outEl.classList.toggle('nowrap', !this.wrap);
    });

    this.outEl.addEventListener('scroll', () => {
      const gap = this.outEl.scrollHeight - this.outEl.scrollTop - this.outEl.clientHeight;
      const atBottom = gap < 28;
      if (!atBottom && this.follow) {
        this.follow = false;
        this.followEl.checked = false;
      } else if (atBottom && !this.follow && !this.terminal) {
        this.follow = true;
        this.followEl.checked = true;
      }
    });

    this.copyBtn.addEventListener('click', async () => {
      const text = this.visibleLines().map((l) => l.text).join('\n');
      try {
        await navigator.clipboard.writeText(text);
        this.copyBtn.textContent = 'Copied';
        setTimeout(() => { this.copyBtn.textContent = 'Copy'; }, 1200);
      } catch {
        this.copyBtn.textContent = 'Copy failed';
        setTimeout(() => { this.copyBtn.textContent = 'Copy'; }, 1200);
      }
    });
  }

  open(jobId, initial) {
    if (this.jobId === jobId && !initial) return;
    this.generation++;
    this.jobId = jobId;
    this.lines = [];
    this.offset = 0;
    this.totalBytes = 0;
    this.terminal = false;
    this.inFlight = false;
    this.follow = true;
    this.followEl.checked = true;
    this.rawLink.href = `/api/jobs/${encodeURIComponent(jobId)}/logs?max=16777216`;
    this.outEl.replaceChildren();
    if (initial && Array.isArray(initial.chunks)) {
      this.ingestChunks(initial.chunks);
      this.offset = initial.nextOffset || 0;
      this.totalBytes = initial.totalBytes || this.offset;
      this.terminal = !!initial.terminal;
      this.rerenderAll();
      if (this.terminal && this.offset >= this.totalBytes) {
        this.statusEl.textContent = initial.state ? `ended (${initial.state})` : 'ended';
        return;
      }
    } else {
      this.statusEl.textContent = 'loading...';
    }
    this.poll(true);
  }

  clear() {
    this.generation++;
    this.jobId = '';
    this.lines = [];
    this.offset = 0;
    this.outEl.replaceChildren();
  }

  ingestChunks(chunks) {
    const appended = [];
    let modifiedLast = false;
    for (const c of chunks || []) {
      const stream = c.stream === 'stderr' ? 'stderr' : 'stdout';
      const parts = String(c.text || '').split('\n');
      for (let i = 0; i < parts.length; i++) {
        const piece = parts[i];
        const isLast = i === parts.length - 1;
        const endedByNewline = !isLast;
        if (isLast && piece === '') continue;
        const prev = this.lines[this.lines.length - 1];
        if (i === 0 && prev && !prev.complete && prev.stream === stream) {
          prev.text += piece;
          if (endedByNewline) prev.complete = true;
          modifiedLast = true;
          continue;
        }
        const line = { num: this.lines.length + 1, stream, text: piece, complete: endedByNewline };
        this.lines.push(line);
        appended.push(line);
      }
    }
    return { appended, modifiedLast };
  }

  visibleLines() {
    const f = compileLogFilter(this.query);
    return this.lines.filter((l) => (this.streamFilter === 'all' || l.stream === this.streamFilter) && f.test(l));
  }

  makeLineEl(line) {
    const row = document.createElement('div');
    row.className = `log-line stream-${line.stream}`;
    const ln = document.createElement('span');
    ln.className = 'log-ln';
    ln.textContent = String(line.num);
    const tag = document.createElement('span');
    tag.className = 'log-stream-tag';
    tag.textContent = line.stream === 'stderr' ? 'ERR' : 'OUT';
    const txt = document.createElement('span');
    txt.className = 'log-line-text';
    appendHighlighted(txt, line.text);
    row.append(ln, tag, txt);
    return row;
  }

  updateCounts() {
    let stderrLines = 0;
    for (const l of this.lines) if (l.stream === 'stderr') stderrLines++;
    this.stderrCountEl.textContent = String(stderrLines);
    const errBtn = this.streamBtns.find((b) => b.dataset.stream === 'stderr');
    if (errBtn) errBtn.classList.toggle('has-stderr', stderrLines > 0);
    const shown = this.outEl.querySelectorAll('.log-line').length;
    const total = this.lines.length;
    const parts = [shown === total ? `${total} lines` : `${shown} / ${total} lines`];
    if (stderrLines > 0) parts.push(`${stderrLines} stderr`);
    parts.push(formatBytes(this.totalBytes));
    this.statsEl.textContent = parts.join(' · ');
  }

  rerenderAll() {
    const f = compileLogFilter(this.query);
    this.searchEl.classList.toggle('bad', f.error !== '');
    this.searchEl.title = f.error;
    const frag = document.createDocumentFragment();
    let shown = 0;
    for (const line of this.lines) {
      if (this.streamFilter !== 'all' && line.stream !== this.streamFilter) continue;
      if (!f.test(line)) continue;
      frag.append(this.makeLineEl(line));
      shown++;
    }
    if (shown === 0) {
      const empty = document.createElement('div');
      empty.className = 'empty-state';
      empty.textContent = this.lines.length === 0
        ? (this.terminal ? 'No output produced.' : 'Waiting for output...')
        : (f.error ? `Invalid regex: ${f.error}` : 'No lines match the current filter.');
      frag.append(empty);
    }
    this.outEl.replaceChildren(frag);
    this.updateCounts();
    if (this.follow) this.scrollToBottom();
  }

  scrollToBottom() {
    this.outEl.scrollTop = this.outEl.scrollHeight;
  }

  async poll(force = false) {
    if (!this.jobId || this.inFlight) return;
    if (this.terminal && !force && this.offset >= this.totalBytes) return;
    const gen = this.generation;
    const id = this.jobId;
    this.inFlight = true;
    let fetchMore = false;
    try {
      const url = `/api/jobs/${encodeURIComponent(id)}/logs?format=chunks&offset=${this.offset}&max=262144`;
      const res = await fetch(url, { cache: 'no-store' });
      if (gen !== this.generation) return;
      if (!res.ok) {
        this.statusEl.textContent = `log error (${res.status})`;
        return;
      }
      const data = await res.json();
      if (gen !== this.generation || !data.ok) return;
      const hadMore = data.next_offset > this.offset;
      this.offset = data.next_offset;
      this.totalBytes = data.total_bytes;
      this.terminal = !!data.terminal;

      if (hadMore) {
        const { appended, modifiedLast } = this.ingestChunks(data.chunks);
        if (modifiedLast || this.outEl.querySelector('.empty-state')) {
          this.rerenderAll();
        } else if (appended.length > 0) {
          const f = compileLogFilter(this.query);
          const frag = document.createDocumentFragment();
          for (const line of appended) {
            if (this.streamFilter !== 'all' && line.stream !== this.streamFilter) continue;
            if (!f.test(line)) continue;
            frag.append(this.makeLineEl(line));
          }
          if (frag.childNodes.length > 0) this.outEl.append(frag);
          this.updateCounts();
          if (this.follow) this.scrollToBottom();
        }
      } else if (this.lines.length === 0) {
        this.rerenderAll();
      }

      if (this.offset < this.totalBytes) {
        this.statusEl.textContent = `loading (${formatBytes(this.offset)} / ${formatBytes(this.totalBytes)})`;
        fetchMore = true;
      } else {
        this.statusEl.textContent = this.terminal ? `ended (${data.state})` : `streaming (${data.state})`;
      }
    } catch {
      if (gen === this.generation) this.statusEl.textContent = 'offline';
    } finally {
      this.inFlight = false;
    }
    if (fetchMore && gen === this.generation) this.poll(true);
  }
}
