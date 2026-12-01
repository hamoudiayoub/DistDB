// The diagram engine. A lesson's steps add, change and remove elements; each step's scene is
// drawn as SVG, and elements that stay keep their identity, so a move between steps animates.

const NS = 'http://www.w3.org/2000/svg';
export const W = 800;
export const H = 480;

// ---------- builders, used by the lesson files ----------

/** A box: a server, a process, a component. (x, y) is its centre. */
export const node = (id, x, y, label, o = {}) => ({ t: 'node', id, x, y, label, w: 128, h: 58, ...o });
/** A cylinder: a disk, a log, a table file. (x, y) is its centre. */
export const disk = (id, x, y, label, o = {}) => ({ t: 'disk', id, x, y, label, w: 104, h: 66, ...o });
/** An arrow between two elements, optionally with a label and moving packets while active. */
export const edge = (id, from, to, o = {}) => ({ t: 'edge', id, from, to, ...o });
/** A small pill of text. (x, y) is its centre. */
export const tag = (id, x, y, text, o = {}) => ({ t: 'tag', id, x, y, text, ...o });
/** A labelled region. (x, y) is its top-left corner. */
export const zone = (id, x, y, w, h, label, o = {}) => ({ t: 'zone', id, x, y, w, h, label, ...o });
/** A small table: a log, key-value pairs, versions. (x, y) is its top-left corner. */
export const rows = (id, x, y, w, rs, o = {}) => ({ t: 'rows', id, x, y, w, rows: rs, ...o });
/** A row of byte cells. (x, y) is its top-left corner. */
export const cells = (id, x, y, cs, o = {}) => ({ t: 'cells', id, x, y, cells: cs, ...o });
/** Free text; lines split on \n. (x, y) is where the first line starts. */
export const note = (id, x, y, text, o = {}) => ({ t: 'note', id, x, y, text, ...o });
/** A horizontal bar chart. (x, y) is its top-left corner. */
export const bars = (id, x, y, w, items, o = {}) => ({ t: 'bars', id, x, y, w, items, ...o });

// ---------- scenes ----------

/**
 * Applies each step's operations in order and returns one scene per step.
 * A step may have: clear, remove (ids, or 'prefix*'), update ({id: props}), add (elements),
 * active (ids that glow or carry packets in that step only), metrics ({id: value}).
 */
export function buildScenes(steps, base = []) {
  const out = [];
  let cur = new Map(base.map((e) => [e.id, e]));
  let metrics = {};
  for (const s of steps) {
    cur = s.clear ? new Map() : new Map(cur);
    for (const id of s.remove ?? []) {
      if (id.endsWith('*')) {
        const p = id.slice(0, -1);
        for (const k of [...cur.keys()]) if (k.startsWith(p)) cur.delete(k);
      } else cur.delete(id);
    }
    for (const [id, p] of Object.entries(s.update ?? {})) {
      if (cur.has(id)) cur.set(id, { ...cur.get(id), ...p });
    }
    for (const e of s.add ?? []) cur.set(e.id, e);
    metrics = { ...metrics, ...(s.metrics ?? {}) };
    out.push({ els: [...cur.values()], active: new Set(s.active ?? []), metrics });
  }
  return out;
}

// ---------- rendering ----------

const esc = (s) => String(s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
const LAYER = { zone: 0, edge: 1, rows: 2, cells: 2, bars: 2, node: 3, disk: 3, note: 4, tag: 5 };
const MONO_W = 7.25; // width of one 12px JetBrains Mono character

function textW(s, size = 12) {
  return String(s).length * MONO_W * (size / 12);
}

function pill(text, tone, cls = '') {
  const w = textW(text, 11.5) + 18;
  return `<g class="pill ${cls} tone-${tone ?? 'slate'}"><rect x="${-w / 2}" y="-12" width="${w}" height="24" rx="12"/><text y="4">${esc(text)}</text></g>`;
}

function markup(e, scene, active) {
  const on = active.has(e.id) ? ' is-active' : '';
  const st = e.state ? ` st-${e.state}` : '';
  switch (e.t) {
    case 'node': {
      const { w, h } = e;
      const ly = e.sub ? -3 : 5;
      let s = `<g class="shape${on}${st} tone-${e.tone ?? 'slate'}">`;
      s += `<rect class="depth" x="${-w / 2}" y="${-h / 2 + 6}" width="${w}" height="${h}" rx="12"/>`;
      s += `<rect class="face" x="${-w / 2}" y="${-h / 2}" width="${w}" height="${h}" rx="12"/>`;
      s += `<text class="label" y="${ly}">${esc(e.label)}</text>`;
      if (e.sub) s += `<text class="sub" y="15">${esc(e.sub)}</text>`;
      if (e.state === 'down') s += `<path class="x" d="M${-w / 2 + 10} ${-h / 2 + 10}L${w / 2 - 10} ${h / 2 - 10}M${w / 2 - 10} ${-h / 2 + 10}L${-w / 2 + 10} ${h / 2 - 10}"/>`;
      s += '</g>';
      if (e.badge) s += `<g transform="translate(0 ${-h / 2 - 2})">${pill(e.badge, e.badgeTone ?? e.tone, 'badge')}</g>`;
      return s;
    }
    case 'disk': {
      const { w, h } = e;
      const ry = 9;
      const top = -h / 2 + ry;
      const bot = h / 2 - ry;
      let s = `<g class="shape cyl${on}${st} tone-${e.tone ?? 'slate'}">`;
      s += `<path class="depth" d="M${-w / 2} ${top + 6}V${bot + 6}A${w / 2} ${ry} 0 0 0 ${w / 2} ${bot + 6}V${top + 6}Z"/>`;
      s += `<path class="face" d="M${-w / 2} ${top}V${bot}A${w / 2} ${ry} 0 0 0 ${w / 2} ${bot}V${top}A${w / 2} ${ry} 0 0 0 ${-w / 2} ${top}Z"/>`;
      s += `<ellipse class="lid" cx="0" cy="${top}" rx="${w / 2}" ry="${ry}"/>`;
      s += `<text class="label" y="${e.sub ? 8 : 14}">${esc(e.label)}</text>`;
      if (e.sub) s += `<text class="sub" y="25">${esc(e.sub)}</text>`;
      s += '</g>';
      if (e.badge) s += `<g transform="translate(0 ${-h / 2 - 4})">${pill(e.badge, e.badgeTone ?? e.tone, 'badge')}</g>`;
      return s;
    }
    case 'tag':
      return `<g class="${on.trim()}${st}">${pill(e.text, e.tone, e.mono === false ? 'sans' : '')}</g>`;
    case 'zone': {
      let s = `<g class="zone${on}${st} tone-${e.tone ?? 'slate'}">`;
      s += `<rect x="0" y="0" width="${e.w}" height="${e.h}" rx="16"/>`;
      if (e.label) s += `<text x="14" y="22">${esc(e.label)}</text>`;
      return s + '</g>';
    }
    case 'note': {
      const lines = String(e.text).split('\n');
      const anchor = e.anchor ?? 'start';
      const cls = `note${on}${st} tone-${e.tone ?? 'slate'}${e.size === 'big' ? ' big' : ''}`;
      return `<text class="${cls}" text-anchor="${anchor}">${lines
        .map((l, i) => `<tspan x="0" dy="${i ? (e.size === 'big' ? 22 : 17) : 0}">${esc(l)}</tspan>`)
        .join('')}</text>`;
    }
    case 'rows': {
      const rh = e.rh ?? 26;
      const cols = e.cols ?? e.rows[0]?.c.map(() => 1) ?? [1];
      const total = cols.reduce((a, b) => a + b, 0);
      const xs = [];
      let acc = 0;
      for (const c of cols) {
        xs.push((acc / total) * e.w);
        acc += c;
      }
      let y = 0;
      let s = `<g class="rows${on}${st} tone-${e.tone ?? 'slate'}">`;
      if (e.title) {
        s += `<text class="rows-title" x="2" y="-9">${esc(e.title)}</text>`;
      }
      s += `<rect class="rows-bg" x="0" y="0" width="${e.w}" height="${Math.max(1, e.rows.length) * rh}" rx="8"/>`;
      e.rows.forEach((r, i) => {
        const rst = r.s ? ` r-${r.s}` : '';
        s += `<g class="row tone-${r.tone ?? e.tone ?? 'slate'}${rst}" transform="translate(0 ${y})">`;
        s += `<rect class="row-bg" x="1" y="1" width="${e.w - 2}" height="${rh - 2}" rx="6"/>`;
        r.c.forEach((c, j) => {
          s += `<text class="cell" x="${xs[j] + 10}" y="${rh / 2 + 4.5}">${esc(c)}</text>`;
        });
        if (r.s === 'strike') s += `<line class="strike" x1="8" x2="${e.w - 8}" y1="${rh / 2}" y2="${rh / 2}"/>`;
        s += '</g>';
        if (i < e.rows.length - 1) s += `<line class="row-sep" x1="8" x2="${e.w - 8}" y1="${y + rh}" y2="${y + rh}"/>`;
        y += rh;
      });
      return s + '</g>';
    }
    case 'cells': {
      const cw = e.cw ?? 34;
      let x = 0;
      let s = `<g class="cells${on}${st}">`;
      for (const c of e.cells) {
        if (c.gap) x += c.gap;
        const w = c.w ?? cw;
        s += `<g class="bcell tone-${c.tone ?? e.tone ?? 'slate'}${c.s ? ` c-${c.s}` : ''}" transform="translate(${x} 0)">`;
        s += `<rect width="${w - 4}" height="34" rx="6"/><text x="${(w - 4) / 2}" y="22">${esc(c.v)}</text>`;
        if (c.sub) s += `<text class="csub" x="${(w - 4) / 2}" y="50">${esc(c.sub)}</text>`;
        s += '</g>';
        x += w;
      }
      return s + '</g>';
    }
    case 'bars': {
      const max = e.max ?? Math.max(...e.items.map((i) => i.value));
      const lw = e.labelW ?? 150;
      const bw = e.w - lw - 90;
      let s = `<g class="bars${on}${st}">`;
      e.items.forEach((it, i) => {
        const y = i * (e.gap ?? 40);
        const f = Math.max(0.004, it.value / max);
        s += `<g class="bar tone-${it.tone ?? 'blue'}" transform="translate(0 ${y})">`;
        s += `<text class="bar-label" x="${lw - 12}" y="17" text-anchor="end">${esc(it.label)}</text>`;
        s += `<rect class="bar-track" x="${lw}" y="4" width="${bw}" height="18" rx="5"/>`;
        s += `<rect class="bar-fill" x="${lw}" y="4" width="${bw}" height="18" rx="5" style="transform:scaleX(${f})"/>`;
        s += `<text class="bar-value" x="${lw + bw * f + 8}" y="18">${esc(it.text ?? it.value)}</text>`;
        s += '</g>';
      });
      return s + '</g>';
    }
    default:
      return '';
  }
}

// Where an edge leaves or enters a box: the border point in the direction of the other end.
function port(e, toward) {
  const dx = toward.x - e.x;
  const dy = toward.y - e.y;
  if (!dx && !dy) return { x: e.x, y: e.y };
  const hw = (e.w ?? 60) / 2 + 6;
  const hh = (e.h ?? 24) / 2 + 6;
  const t = Math.min(dx ? hw / Math.abs(dx) : Infinity, dy ? hh / Math.abs(dy) : Infinity);
  return { x: e.x + dx * t, y: e.y + dy * t };
}

function centre(e) {
  if (e.t === 'tag') return { x: e.x, y: e.y, w: textW(e.text, 11.5) + 18, h: 24 };
  if (e.t === 'zone') return { x: e.x + e.w / 2, y: e.y + e.h / 2, w: e.w, h: e.h };
  if (e.t === 'rows') {
    const h = (e.rh ?? 26) * Math.max(1, e.rows.length);
    return { x: e.x + e.w / 2, y: e.y + h / 2, w: e.w, h };
  }
  if (e.t === 'cells') {
    const w = e.cells.reduce((a, c) => a + (c.w ?? e.cw ?? 34) + (c.gap ?? 0), 0);
    return { x: e.x + w / 2, y: e.y + 17, w, h: 34 };
  }
  return { x: e.x, y: e.y, w: e.w, h: e.h };
}

function edgeMarkup(e, byId, active) {
  const a = byId.get(e.from);
  const b = byId.get(e.to);
  if (!a || !b) return '';
  const ca = centre(a);
  const cb = centre(b);
  const p = port(ca, cb);
  const q = port(cb, ca);
  const mx = (p.x + q.x) / 2;
  const my = (p.y + q.y) / 2;
  const len = Math.hypot(q.x - p.x, q.y - p.y) || 1;
  const bend = e.bend ?? 0;
  const cx = mx - ((q.y - p.y) / len) * bend;
  const cy = my + ((q.x - p.x) / len) * bend;
  const d = bend ? `M${p.x} ${p.y}Q${cx} ${cy} ${q.x} ${q.y}` : `M${p.x} ${p.y}L${q.x} ${q.y}`;
  // the label sits on the curve's midpoint
  // (or wherever the lesson pins it with `la: [x, y]`, when the midpoint is crowded)
  const lx = e.la ? e.la[0] : bend ? 0.25 * p.x + 0.5 * cx + 0.25 * q.x : mx;
  const ly = e.la ? e.la[1] : bend ? 0.25 * p.y + 0.5 * cy + 0.25 * q.y : my;
  const on = active.has(e.id);
  const tone = e.tone ?? 'slate';
  const head = (from, to) => {
    const ang = Math.atan2(to.y - from.y, to.x - from.x);
    const s = 9;
    const x1 = to.x - s * Math.cos(ang - 0.42);
    const y1 = to.y - s * Math.sin(ang - 0.42);
    const x2 = to.x - s * Math.cos(ang + 0.42);
    const y2 = to.y - s * Math.sin(ang + 0.42);
    return `<path class="head" d="M${to.x} ${to.y}L${x1} ${y1}L${x2} ${y2}Z"/>`;
  };
  const tipFrom = bend ? { x: cx, y: cy } : p;
  const tipTo = bend ? { x: cx, y: cy } : q;
  let s = `<g class="edge tone-${tone}${on ? ' is-active' : ''}${e.dashed ? ' dashed' : ''}${e.state ? ` st-${e.state}` : ''}">`;
  s += `<path class="line" d="${d}"/>`;
  const dir = e.dir ?? 'fwd';
  if (dir === 'fwd' || dir === 'both') s += head(tipFrom, q);
  if (dir === 'back' || dir === 'both') s += head(tipTo, p);
  if (on && e.flow !== false) {
    const dur = (e.speed ?? 1.5) + 's';
    const back = dir === 'back';
    const motion = (begin) =>
      `<circle class="packet" r="4.5"><animateMotion dur="${dur}" begin="${begin}" repeatCount="indefinite" path="${d}"${back ? ' keyPoints="1;0" keyTimes="0;1" calcMode="linear"' : ''}/></circle>`;
    s += motion('0s') + motion(`-${(e.speed ?? 1.5) / 2}s`);
    if (dir === 'both') {
      s += `<circle class="packet alt" r="4.5"><animateMotion dur="${dur}" begin="-0.4s" repeatCount="indefinite" path="${d}" keyPoints="1;0" keyTimes="0;1" calcMode="linear"/></circle>`;
    }
  }
  if (e.label) s += `<g transform="translate(${lx} ${ly})">${pill(e.label, tone, 'edge-label')}</g>`;
  return s + '</g>';
}

export class Stage {
  constructor(svg) {
    this.svg = svg;
    this.layers = [...Array(6)].map((_, i) => {
      const g = document.createElementNS(NS, 'g');
      g.setAttribute('class', `layer layer-${i}`);
      svg.appendChild(g);
      return g;
    });
    this.items = new Map();
  }

  /** Draws a scene. With animate false, everything snaps into place. */
  render(scene, animate = true) {
    const byId = new Map(scene.els.map((e) => [e.id, e]));
    const seen = new Set();
    this.svg.classList.toggle('no-anim', !animate);
    for (const e of scene.els) {
      seen.add(e.id);
      const layer = this.layers[LAYER[e.t] ?? 3];
      let item = this.items.get(e.id);
      if (item && item.t !== e.t) {
        item.g.remove();
        item = null;
      }
      const isEdge = e.t === 'edge';
      const html = isEdge ? edgeMarkup(e, byId, scene.active) : markup(e, scene, scene.active);
      const pos = isEdge ? '' : `translate(${e.x}px, ${e.y}px)`;
      if (!item) {
        const g = document.createElementNS(NS, 'g');
        g.setAttribute('class', 'item entering');
        g.style.transform = pos;
        g.innerHTML = html;
        layer.appendChild(g);
        item = { t: e.t, g, html };
        this.items.set(e.id, item);
        if (animate) requestAnimationFrame(() => requestAnimationFrame(() => g.classList.remove('entering')));
        else g.classList.remove('entering');
      } else {
        item.g.classList.remove('leaving');
        if (item.html !== html) {
          item.g.innerHTML = html;
          item.html = html;
        }
        item.g.style.transform = pos;
        if (item.g.parentNode !== layer) layer.appendChild(item.g);
      }
      if (item.timer) {
        clearTimeout(item.timer);
        item.timer = null;
      }
    }
    for (const [id, item] of this.items) {
      if (seen.has(id)) continue;
      if (!animate) {
        item.g.remove();
        this.items.delete(id);
        continue;
      }
      if (item.timer) continue;
      item.g.classList.add('leaving');
      item.timer = setTimeout(() => {
        item.g.remove();
        this.items.delete(id);
      }, 420);
    }
  }

  clear() {
    for (const item of this.items.values()) item.g.remove();
    this.items.clear();
  }
}
