import { Stage, buildScenes, W, H } from './scene.js';
import { MODULES, LESSONS, GLOSSARY, HERO } from './content.js';

const $ = (s, el = document) => el.querySelector(s);
const view = $('#view');
if ('scrollRestoration' in history) history.scrollRestoration = 'manual';

// ---------- small helpers ----------

const store = {
  get(k, d) {
    try {
      const v = localStorage.getItem(k);
      return v == null ? d : JSON.parse(v);
    } catch {
      return d;
    }
  },
  set(k, v) {
    try {
      localStorage.setItem(k, JSON.stringify(v));
    } catch {
      /* private mode: progress just isn't kept */
    }
  },
};
const progress = store.get('distdb-progress', {});
const saveProgress = (id, n) => {
  if ((progress[id] ?? 0) < n) {
    progress[id] = n;
    store.set('distdb-progress', progress);
  }
};
const isDone = (l) => (progress[l.id] ?? 0) >= l.steps.length;
const esc = (s) => String(s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
const strip = (s) => String(s).replace(/<[^>]+>/g, '');
const slug = (s) => s.toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-|-$/g, '');

const KIND = {
  problem: ['Problem', 'red'],
  idea: ['Key idea', 'violet'],
  how: ['How it works', 'blue'],
  rule: ['Rule', 'amber'],
  failure: ['What can go wrong', 'red'],
  fix: ['The fix', 'teal'],
  proof: ['Proof', 'green'],
  result: ['Measured', 'green'],
  intro: ['Start here', 'teal'],
  recap: ['Recap', 'violet'],
};
const CALLOUT = {
  key: ['Key idea', 'violet'],
  know: ['Good to know', 'teal'],
  bug: ['A real bug', 'red'],
  code: ['In the code', 'blue'],
  number: ['Measured', 'green'],
  analogy: ['Think of it as', 'amber'],
  interview: ['Interview angle', 'pink'],
};
const LEVEL_TONE = { Beginner: 'green', Intermediate: 'amber', Advanced: 'red' };

const ICON = {
  clock: '<svg viewBox="0 0 24 24"><circle cx="12" cy="12" r="9"/><path d="M12 7v5l3 2"/></svg>',
  steps: '<svg viewBox="0 0 24 24"><path d="M8 6h12M8 12h12M8 18h12M4 6h.01M4 12h.01M4 18h.01"/></svg>',
  level: '<svg viewBox="0 0 24 24"><path d="M5 19v-4M10 19v-8M15 19v-11M20 19V5"/></svg>',
  left: '<svg viewBox="0 0 24 24"><path d="M19 12H5M11 6l-6 6 6 6"/></svg>',
  right: '<svg viewBox="0 0 24 24"><path d="M5 12h14M13 6l6 6-6 6"/></svg>',
  replay: '<svg viewBox="0 0 24 24"><path d="M4 12a8 8 0 1 0 2.4-5.7L4 8.5M4 4v4.5h4.5"/></svg>',
  play: '<svg viewBox="0 0 24 24"><path d="M8 5v14l11-7z"/></svg>',
  pause: '<svg viewBox="0 0 24 24"><path d="M8 5v14M16 5v14"/></svg>',
  chev: '<svg class="chev" viewBox="0 0 24 24"><path d="m9 6 6 6-6 6"/></svg>',
};

function codeBlock(src) {
  const lines = src.split('\n').map((l) => {
    const e = esc(l);
    const m = e.match(/^(\s*)(--|\/\/|#)(.*)$/);
    return m ? `${m[1]}<span class="c">${m[2]}${m[3]}</span>` : e;
  });
  return `<div class="code">${lines.join('\n')}</div>`;
}

function para(b) {
  return b.trim().startsWith('<') ? b : `<p>${b}</p>`;
}

// ---------- the drawer ----------

const drawer = $('#drawer');
const scrim = $('#scrim');
function openDrawer(open) {
  drawer.classList.toggle('open', open);
  scrim.classList.toggle('open', open);
  drawer.setAttribute('aria-hidden', String(!open));
  if (open) renderDrawer();
}
function renderDrawer() {
  const cur = location.hash.match(/^#\/learn\/([^/]+)/)?.[1];
  $('#drawer-body').innerHTML = MODULES.map((m) => {
    const done = m.lessons.filter(isDone).length;
    const open = m.lessons.some((l) => l.id === cur) || (!cur && m === MODULES[0]);
    return `<div class="mod tone-${m.tone}${open ? ' open' : ''}">
      <button class="mod-head">${ICON.chev}<span class="mod-dot"></span><span>${m.num}. ${esc(m.title)}</span><span class="count">${done}/${m.lessons.length}</span></button>
      <div class="mod-lessons">${m.lessons
        .map((l) => `<a href="#/learn/${l.id}/1" class="${l.id === cur ? 'on' : ''}">${esc(l.title)}${isDone(l) ? '<span class="tick">✓</span>' : ''}</a>`)
        .join('')}</div></div>`;
  }).join('');
  const total = LESSONS.length;
  const done = LESSONS.filter(isDone).length;
  $('#drawer-foot').innerHTML = `<div class="progress-row"><span>Progress</span><span>${done} / ${total}</span></div>
    <div class="progress-bar"><span style="width:${(done / total) * 100}%"></span></div>`;
  for (const b of drawer.querySelectorAll('.mod-head')) b.onclick = () => b.parentElement.classList.toggle('open');
}
$('#menu-btn').onclick = () => openDrawer(true);
$('#drawer-close').onclick = () => openDrawer(false);
scrim.onclick = () => openDrawer(false);
drawer.addEventListener('click', (e) => {
  if (e.target.closest('.mod-lessons a')) openDrawer(false);
});

// ---------- theme ----------

$('#theme-btn').onclick = () => {
  const dark =
    document.documentElement.dataset.theme === 'dark' ||
    (!document.documentElement.dataset.theme && matchMedia('(prefers-color-scheme: dark)').matches);
  const next = dark ? 'light' : 'dark';
  document.documentElement.dataset.theme = next;
  try {
    localStorage.setItem('distdb-theme', next);
  } catch {
    /* ignore */
  }
};

// ---------- lightbox ----------

const lightbox = $('#lightbox');
function showShot(src, cap) {
  $('#lightbox-img').src = src;
  $('#lightbox-img').alt = cap;
  $('#lightbox-cap').textContent = cap;
  lightbox.hidden = false;
}
lightbox.onclick = () => (lightbox.hidden = true);

// ---------- search ----------

const INDEX = [];
for (const m of MODULES) {
  for (const l of m.lessons) {
    INDEX.push({ title: l.title, where: `${m.num}. ${m.title}`, text: l.sub, href: `#/learn/${l.id}/1`, w: 3 });
    l.steps.forEach((s, i) =>
      INDEX.push({
        title: s.title,
        where: `${l.title} · step ${i + 1}`,
        text: strip([...(s.body ?? []), s.callout?.text ?? ''].join(' ')),
        href: `#/learn/${l.id}/${i + 1}`,
        w: 2,
      }),
    );
  }
}
for (const g of GLOSSARY) INDEX.push({ title: g.term, where: 'Glossary', text: strip(g.def), href: `#/glossary/${slug(g.term)}`, w: 4 });

const search = $('#search');
const sInput = $('#search-input');
const sList = $('#search-results');
let sSel = 0;
let sHits = [];
function openSearch() {
  search.hidden = false;
  sInput.value = '';
  runSearch();
  sInput.focus();
}
function closeSearch() {
  search.hidden = true;
}
function runSearch() {
  const q = sInput.value.trim().toLowerCase();
  const words = q.split(/\s+/).filter(Boolean);
  if (!words.length) {
    sHits = INDEX.filter((x) => x.w === 3).slice(0, 8);
  } else {
    sHits = INDEX.map((x) => {
      const t = x.title.toLowerCase();
      const body = x.text.toLowerCase();
      let score = 0;
      for (const w of words) {
        if (t.includes(w)) score += 10 + (t.startsWith(w) ? 5 : 0);
        else if (body.includes(w)) score += 3;
        else return null;
      }
      return { ...x, score: score + x.w };
    })
      .filter(Boolean)
      .sort((a, b) => b.score - a.score)
      .slice(0, 14);
  }
  sSel = 0;
  drawHits(words);
}
function snippet(text, words) {
  if (!words.length) return text;
  const lower = text.toLowerCase();
  const i = Math.min(...words.map((w) => lower.indexOf(w)).filter((i) => i >= 0), text.length);
  const from = Math.max(0, i - 40);
  return (from ? '…' : '') + text.slice(from, from + 140);
}
function drawHits(words = []) {
  sList.innerHTML = sHits.length
    ? sHits
        .map(
          (h, i) =>
            `<li class="${i === sSel ? 'sel' : ''}"><a href="${h.href}"><small>${esc(h.where)}</small><span>${esc(h.title)}</span><em>${esc(snippet(h.text, words))}</em></a></li>`,
        )
        .join('')
    : '<li class="empty">Nothing found. Try “Raft”, “lock”, “split” or “fsync”.</li>';
}
sInput.oninput = runSearch;
sInput.onkeydown = (e) => {
  if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
    e.preventDefault();
    sSel = (sSel + (e.key === 'ArrowDown' ? 1 : -1) + sHits.length) % Math.max(1, sHits.length);
    drawHits(sInput.value.trim().toLowerCase().split(/\s+/).filter(Boolean));
    sList.querySelector('.sel')?.scrollIntoView({ block: 'nearest' });
  } else if (e.key === 'Enter' && sHits[sSel]) {
    location.hash = sHits[sSel].href;
    closeSearch();
  }
};
sList.onclick = (e) => {
  if (e.target.closest('a')) closeSearch();
};
search.onclick = (e) => {
  if (e.target === search) closeSearch();
};
$('#search-btn').onclick = openSearch;

// ---------- pages ----------

let page = null; // the current page's cleanup and key handler

function setPage(p) {
  page?.cleanup?.();
  page = p;
}

function svgStage(extraClass = '') {
  return `<div class="stage ${extraClass}"><svg viewBox="0 0 ${W} ${H}" role="img"></svg></div>`;
}

// Home

function renderHome() {
  const lessonsTotal = LESSONS.length;
  const steps = LESSONS.reduce((a, l) => a + l.steps.length, 0);
  const firstOpen = LESSONS.find((l) => !isDone(l)) ?? LESSONS[0];
  view.innerHTML = `<div class="home">
    <section class="hero">
      <div>
        <div class="eyebrow">An interactive course · ${lessonsTotal} lessons · ${steps} steps</div>
        <h1>How a distributed SQL database really works. <span>Built from scratch, explained step by step.</span></h1>
        <p class="lead">DistDB is a distributed SQL database written in Java: an LSM storage engine, Raft, a sharded key space,
        Percolator transactions, a cost-based planner and PostgreSQL's wire protocol. These lessons follow real requests
        through its real code, one animated step at a time.</p>
        <div class="hero-actions">
          <a class="btn primary" href="#/learn/${firstOpen.id}/1">${progress[firstOpen.id] ? 'Continue' : 'Start the course'} ${ICON.right}</a>
          <a class="btn" href="https://github.com/hamoudiayoub/DistDB" target="_blank" rel="noopener">Read the code</a>
        </div>
      </div>
      <div class="card hero-art">${svgStage()}</div>
    </section>
    <section class="stats">
      ${HERO.stats.map((s) => `<div class="card stat tone-${s.tone}"><b>${s.value}</b><span>${s.text}</span></div>`).join('')}
    </section>
    <h2 class="section-h">The course</h2>
    <p class="section-p">Seven modules, from bytes on one disk to a cluster that survives <code>kill -9</code>. Each lesson is
    short: a problem, the idea that solves it, how DistDB does it, and the test that proves it.</p>
    <section class="modules">
      ${MODULES.map(
        (m) => `<article class="card module tone-${m.tone}">
        <div class="module-top"><span class="mod-dot"></span><span class="module-num">MODULE ${m.num}</span></div>
        <h3>${esc(m.title)}</h3>
        <p>${m.blurb}</p>
        <ol>${m.lessons
          .map(
            (l) =>
              `<li><a href="#/learn/${l.id}/1"><span>${esc(l.title)}</span><small class="${isDone(l) ? 'done' : ''}">${isDone(l) ? '✓ done' : `${l.minutes} min`}</small></a></li>`,
          )
          .join('')}</ol>
      </article>`,
      ).join('')}
    </section>
    <h2 class="section-h">Run it yourself</h2>
    <p class="section-p">Everything in these lessons runs on your machine. Start an eight-node cluster, connect with <code>psql</code>, and kill nodes while it serves.</p>
    <section class="two">
      <div class="card block">
        <h3>With Docker</h3>
        <p>The image is on Docker Hub. One container runs a whole cluster in one process, with the shell:</p>
        ${codeBlock('docker run --rm -it ayoubhamoudi/distdb demo')}
        <p style="margin-top:12px">Or clone the repo for three placement-driver nodes, five data nodes, Prometheus and Grafana:</p>
        ${codeBlock('docker compose up -d\npsql -h 127.0.0.1 -p 5433 -U distdb')}
      </div>
      <div class="card block">
        <h3>The two books behind it</h3>
        <p>Every layer started as a chapter, then became code, then a test that tries to break it.</p>
        <div class="books">
          <div class="book tone-blue"><i></i><div><b>Designing Data-Intensive Applications</b><span>Martin Kleppmann: the why. Replication, partitioning, transactions, consistency.</span></div></div>
          <div class="book tone-amber"><i></i><div><b>Database Internals</b><span>Alex Petrov: the how. Storage engines, LSM trees, consensus.</span></div></div>
        </div>
        <p style="margin-top:14px">Also read along the way: the Raft paper and Ongaro's thesis, Google's Percolator paper, and the designs of TiKV and CockroachDB.</p>
      </div>
    </section>
    <footer class="foot">
      <span>DistDB, explained · built by Ayoub Hamoudi</span>
      <span><a href="https://github.com/hamoudiayoub/DistDB" target="_blank" rel="noopener">GitHub</a> · <a href="#/glossary">Glossary</a></span>
    </footer>
  </div>`;

  const stage = new Stage($('.hero-art svg'));
  const scenes = buildScenes(HERO.steps);
  let i = 0;
  stage.render(scenes[0], false);
  const t = setInterval(() => {
    i = (i + 1) % scenes.length;
    stage.render(scenes[i]);
  }, 2600);
  setPage({ cleanup: () => clearInterval(t) });
}

// Glossary

function renderGlossary(focus) {
  const lessonById = new Map(LESSONS.map((l) => [l.id, l]));
  view.innerHTML = `<div class="gloss">
    <div class="eyebrow">Glossary</div>
    <h1>The words, in plain language</h1>
    <p>Every term the lessons use, explained without jargon, with the lessons that show it in action.</p>
    <input class="gloss-filter" id="gloss-filter" placeholder="Filter terms…" autocomplete="off">
    <div class="terms">${GLOSSARY.map(
      (g) => `<article class="card term" id="t-${slug(g.term)}" data-k="${esc((g.term + ' ' + (g.aka ?? '') + ' ' + strip(g.def)).toLowerCase())}">
        <h3>${esc(g.term)}${g.aka ? `<small>${esc(g.aka)}</small>` : ''}</h3>
        <p>${g.def}</p>
        ${g.see?.length ? `<div class="see">${g.see.map((id) => lessonById.get(id)).filter(Boolean).map((l) => `<a href="#/learn/${l.id}/1">→ ${esc(l.title)}</a>`).join('')}</div>` : ''}
      </article>`,
    ).join('')}</div>
  </div>`;
  $('#gloss-filter').oninput = (e) => {
    const q = e.target.value.trim().toLowerCase();
    for (const t of view.querySelectorAll('.term')) t.hidden = q && !t.dataset.k.includes(q);
  };
  if (focus) {
    const el = document.getElementById(`t-${focus}`);
    if (el) {
      el.scrollIntoView({ block: 'center' });
      el.classList.add('flash');
    }
  } else window.scrollTo(0, 0);
  setPage({});
}

// Lesson

function renderLesson(id, n) {
  const lesson = LESSONS.find((l) => l.id === id);
  if (!lesson) return renderHome();
  const mod = MODULES.find((m) => m.lessons.includes(lesson));
  const idx = LESSONS.indexOf(lesson);
  const next = LESSONS[idx + 1];
  const N = lesson.steps.length;
  const scenes = buildScenes(lesson.steps, lesson.base ?? []);
  let cur = Math.min(Math.max(1, n || 1), N) - 1;

  view.innerHTML = `<div class="lesson tone-${mod.tone}">
    <div class="lesson-main">
      <div class="lesson-head">
        <div class="crumbs"><a href="#/">Course</a> / ${mod.num}. ${esc(mod.title)} / Lesson ${mod.lessons.indexOf(lesson) + 1} of ${mod.lessons.length}</div>
        <div class="title-row">
          <h1>${esc(lesson.title)}</h1>
          <div class="chips">
            <span class="chip tone-amber">${ICON.clock}${lesson.minutes} min</span>
            <span class="chip tone-${LEVEL_TONE[lesson.level] ?? 'green'}">${ICON.level}${lesson.level}</span>
            <span class="chip tone-violet">${ICON.steps}${N} steps</span>
          </div>
        </div>
        <p class="sub">${lesson.sub}</p>
      </div>
      <div class="card stage-card">
        ${lesson.metrics?.length ? `<div class="metrics">${lesson.metrics.map((m) => `<div class="metric" data-m="${m.id}"><b>${esc(m.label)}</b><span>—</span></div>`).join('')}</div>` : ''}
        ${svgStage()}
        <div class="stage-foot">
          <div class="legend">${(lesson.legend ?? []).map((l) => `<span class="tone-${l.tone}"><i></i>${esc(l.text)}</span>`).join('')}</div>
          <div class="stage-ctrl">
            <button class="icon-btn" id="replay" title="Replay this step (R)" aria-label="Replay this step">${ICON.replay}</button>
            <button class="icon-btn" id="play" title="Play through the steps (Space)" aria-label="Play through the steps">${ICON.play}</button>
          </div>
        </div>
      </div>
      <div class="card stepper-card">
        <div class="stepper-top"><span>In this lesson</span><span id="step-count"></span></div>
        <div class="stepper" id="stepper"><span class="fill"></span>${lesson.steps
          .map((s, i) => `<button class="dot" data-i="${i}" aria-label="Step ${i + 1}: ${esc(s.label ?? s.title)}">${i + 1}<span class="cap">${esc(s.label ?? s.title)}</span></button>`)
          .join('')}</div>
      </div>
    </div>
    <div class="lesson-side">
      <div class="card panel">
        <div class="panel-top"><span class="step-no" id="step-no"></span><span class="kind" id="kind"></span></div>
        <div class="panel-body" id="panel-body"></div>
        <div class="panel-nav">
          <button class="btn" id="back">${ICON.left} Back</button>
          <button class="btn primary" id="next"><span id="next-label">Next</span>${ICON.right}</button>
        </div>
        <div class="keys"><kbd>←</kbd><kbd>→</kbd> step · <kbd>R</kbd> replay · <kbd>Space</kbd> play</div>
      </div>
      <div class="card learn">
        <h3>You'll learn</h3>
        <ul id="learn">${lesson.learn.map(([t]) => `<li><span class="box"></span><span>${t}</span></li>`).join('')}</ul>
      </div>
      ${next ? `<a class="card next-lesson" href="#/learn/${next.id}/1"><small>Next lesson</small><strong>${esc(next.title)} →</strong></a>` : `<a class="card next-lesson" href="#/glossary"><small>You finished the course</small><strong>Browse the glossary →</strong></a>`}
    </div>
  </div>`;

  const stage = new Stage($('.stage svg', view));
  const panel = $('#panel-body');
  let timer = null;
  let lastMetrics = {};

  function show(i, animate = true, fromScene = null) {
    cur = i;
    const s = lesson.steps[i];
    if (fromScene) stage.render(fromScene, false);
    stage.render(scenes[i], animate);
    // metrics
    for (const el of view.querySelectorAll('.metric')) {
      const v = scenes[i].metrics[el.dataset.m];
      const span = el.querySelector('span');
      const val = v == null ? '—' : String(v);
      const changed = animate && lastMetrics[el.dataset.m] !== v && v != null;
      span.textContent = val;
      el.classList.remove('changed');
      if (changed) {
        void el.offsetWidth;
        el.classList.add('changed');
      }
    }
    lastMetrics = scenes[i].metrics;
    // panel
    const [kText, kTone] = KIND[s.kind] ?? KIND.how;
    $('#step-no').textContent = `Step ${i + 1} / ${N}`;
    const kind = $('#kind');
    kind.textContent = kText;
    kind.className = `kind tone-${kTone}`;
    let html = `<h2>${s.title}</h2>${(s.body ?? []).map(para).join('')}`;
    if (s.code) html += codeBlock(s.code);
    if (s.callout) {
      const [ct, ctone] = CALLOUT[s.callout.kind] ?? CALLOUT.key;
      html += `<div class="callout tone-${ctone}"><b class="t">${s.callout.title ?? ct}</b><p>${s.callout.text}</p></div>`;
    }
    if (s.after) html += s.after.map(para).join('');
    if (s.shot) html += `<button class="shot" data-src="${s.shot.src}" data-cap="${esc(s.shot.cap)}"><img src="${s.shot.src}" alt="${esc(s.shot.cap)}" loading="lazy"><span class="shot-cap">${esc(s.shot.cap)} · click to enlarge</span></button>`;
    panel.innerHTML = html;
    panel.scrollTop = 0;
    for (const b of panel.querySelectorAll('.shot')) b.onclick = () => showShot(b.dataset.src, b.dataset.cap);
    // nav
    $('#back').disabled = i === 0;
    const nx = lesson.steps[i + 1];
    $('#next-label').textContent = nx ? `Next: ${nx.label ?? nx.title}` : next ? `Next lesson: ${next.title}` : 'Finish';
    $('#step-count').textContent = `Step ${i + 1} of ${N}`;
    // stepper
    const dots = view.querySelectorAll('.dot');
    dots.forEach((d, j) => {
      d.classList.toggle('on', j === i);
      d.classList.toggle('done', j < i);
    });
    const first = dots[0];
    const at = dots[i];
    $('.stepper .fill').style.width = `${at.offsetLeft - first.offsetLeft}px`;
    // keep the current dot in view on narrow screens, without scrolling the page itself
    const strip = $('#stepper');
    strip.scrollTo({ left: at.offsetLeft - strip.clientWidth / 2 + at.offsetWidth / 2, behavior: animate ? 'smooth' : 'auto' });
    // learned
    view.querySelectorAll('#learn li').forEach((li, j) => li.classList.toggle('got', i + 1 >= lesson.learn[j][1]));
    saveProgress(lesson.id, i + 1);
    const want = `#/learn/${lesson.id}/${i + 1}`;
    if (location.hash !== want) history.replaceState(null, '', want);
  }

  function go(i) {
    if (i < 0) return;
    if (i >= N) {
      stopPlay();
      location.hash = next ? `#/learn/${next.id}/1` : '#/glossary';
      return;
    }
    show(i);
  }
  function stopPlay() {
    clearInterval(timer);
    timer = null;
    $('#play').innerHTML = ICON.play;
  }
  function togglePlay() {
    if (timer) return stopPlay();
    $('#play').innerHTML = ICON.pause;
    timer = setInterval(() => {
      if (cur + 1 >= N) return stopPlay();
      show(cur + 1);
    }, 7000);
  }
  const replay = () => show(cur, true, cur > 0 ? scenes[cur - 1] : { els: [], active: new Set(), metrics: {} });

  $('#back').onclick = () => {
    stopPlay();
    go(cur - 1);
  };
  $('#next').onclick = () => {
    stopPlay();
    go(cur + 1);
  };
  $('#replay').onclick = replay;
  $('#play').onclick = togglePlay;
  $('#stepper').onclick = (e) => {
    const d = e.target.closest('.dot');
    if (d) {
      stopPlay();
      show(+d.dataset.i);
    }
  };

  window.scrollTo(0, 0);
  show(cur, false);
  requestAnimationFrame(() => show(cur, false)); // fonts and layout settle: place the stepper fill again

  setPage({
    cleanup: stopPlay,
    key(e) {
      if (e.key === 'ArrowRight') go(cur + 1);
      else if (e.key === 'ArrowLeft') go(cur - 1);
      else if (e.key === 'r' || e.key === 'R') replay();
      else if (e.key === ' ') togglePlay();
      else return false;
      return true;
    },
    goto(i) {
      if (i !== cur) show(i);
    },
    lessonId: lesson.id,
  });
}

// ---------- routing and keys ----------

function route() {
  const h = location.hash || '#/';
  const m = h.match(/^#\/learn\/([^/]+)(?:\/(\d+))?/);
  document.querySelectorAll('.top-link').forEach((a) => a.classList.toggle('on', h.startsWith('#/glossary') && a.getAttribute('href') === '#/glossary'));
  if (m) {
    // moving between steps of the lesson on screen: no full redraw
    if (page?.lessonId === m[1]) return page.goto((+m[2] || 1) - 1);
    renderLesson(m[1], +m[2] || 1);
  } else if (h.startsWith('#/glossary')) renderGlossary(h.split('/')[2]);
  else renderHome();
  openDrawer(false);
}
window.addEventListener('hashchange', route);

document.addEventListener('keydown', (e) => {
  if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === 'k') {
    e.preventDefault();
    search.hidden ? openSearch() : closeSearch();
    return;
  }
  if (e.key === 'Escape') {
    closeSearch();
    openDrawer(false);
    lightbox.hidden = true;
    return;
  }
  if (!search.hidden || e.target.matches('input, textarea') || e.ctrlKey || e.metaKey || e.altKey) return;
  if (e.key === '/' ) {
    e.preventDefault();
    openSearch();
    return;
  }
  if (page?.key?.(e)) e.preventDefault();
});

route();
