import { node, disk, edge, tag, zone, rows, cells, note } from '../scene.js';

const TONE = { r1: 'blue', r2: 'green', r3: 'amber', r4: 'violet', r9: 'pink' };
const SEG = (v, r, w = 170, o = {}) => ({ v, w, tone: TONE[r] ?? 'slate', sub: r, ...o });

// four nodes, each hosting three replicas; ★ marks the leader of a range
const PLACE = {
  n1: [['r1', true], ['r2'], ['r4']],
  n2: [['r1'], ['r2', true], ['r3']],
  n3: [['r1'], ['r3', true], ['r4']],
  n4: [['r2'], ['r3'], ['r4', true]],
};
const ZX = { n1: 40, n2: 230, n3: 420, n4: 610 };
function cluster(y = 170) {
  const out = [];
  for (const [n, reps] of Object.entries(PLACE)) {
    out.push(zone(`z-${n}`, ZX[n], y, 150, 170, `node ${n.slice(1)}`, { tone: 'slate' }));
    reps.forEach(([r, lead], i) => out.push(tag(`${n}-${r}`, ZX[n] + 75, y + 55 + i * 40, `${r}${lead ? ' ★ leader' : ''}`, { tone: TONE[r] })));
  }
  return out;
}

const ranges = {
  id: 'ranges-and-multi-raft',
  title: 'Ranges and Multi-Raft',
  sub: 'One Raft group holds one machine\'s worth of data. DistDB cuts the key space into ranges, makes each one its own Raft group, and spreads them over many nodes.',
  minutes: 9,
  level: 'Intermediate',
  metrics: [
    { id: 'ranges', label: 'Ranges' },
    { id: 'groups', label: 'Raft groups' },
    { id: 'route', label: 'Routing' },
  ],
  legend: [
    { tone: 'blue', text: 'range r1' },
    { tone: 'green', text: 'r2' },
    { tone: 'amber', text: 'r3' },
    { tone: 'violet', text: 'r4' },
  ],
  learn: [
    ['Why one Raft group does not scale', 1],
    ['What a range is', 2],
    ['How many ranges share one node and one disk', 4],
    ['What the placement driver does, and does not, decide', 5],
    ['How clients find a key, and recover from stale routes', 7],
  ],
  steps: [
    {
      label: 'One group',
      kind: 'problem',
      title: 'One Raft group is not a database',
      body: [
        'With one Raft group, every write in the whole database goes through <b>one leader</b>, and every node stores <b>everything</b>. Adding machines adds copies, not capacity.',
        'To grow, the data itself has to be split, so that different leaders on different machines handle different parts of it.',
      ],
      add: [
        cells('ks', 60, 60, [SEG('the entire key space', 'one group', 680, { tone: 'slate' })]),
        zone('g', 120, 170, 560, 170, 'one Raft group', { tone: 'slate' }),
        node('a', 230, 255, 'node 1', { sub: 'all data', tone: 'violet', w: 130, badge: 'leader' }),
        node('b', 400, 255, 'node 2', { sub: 'all data', tone: 'slate', w: 130 }),
        node('c', 570, 255, 'node 3', { sub: 'all data', tone: 'slate', w: 130 }),
        tag('bn', 400, 400, 'every write → one leader', { tone: 'red' }),
      ],
      active: ['a', 'bn'],
      metrics: { ranges: '1', groups: '1', route: 'trivial' },
    },
    {
      label: 'Ranges',
      kind: 'idea',
      title: 'Cut the key space into ranges',
      body: [
        'A <b>range</b> is a contiguous slice of the sorted key space, <code>[start, end)</code>. Because keys sort like values (lesson 2), a range holds neighbouring rows of a table.',
        'Each range is replicated by <b>its own Raft group</b> of three replicas, with its own leader, its own log, its own elections. That is <b>Multi-Raft</b>.',
      ],
      update: { ks: { cells: [SEG('−∞ … "g"', 'r1'), SEG('"g" … "n"', 'r2'), SEG('"n" … "t"', 'r3'), SEG('"t" … +∞', 'r4')] } },
      remove: ['g', 'a', 'b', 'c', 'bn'],
      add: [note('n', 60, 200, 'Four ranges, four Raft groups,\nfour leaders that work in parallel.', { size: 'big' })],
      active: ['ks'],
      metrics: { ranges: '4', groups: '4' },
    },
    {
      label: 'Spread',
      kind: 'how',
      title: 'Replicas spread over the nodes',
      body: [
        'Every node hosts replicas of <b>many</b> ranges, and leads some of them. Here four nodes host 12 replicas, 3 per range, with one leader each.',
        'Lose node 3, and ranges r1, r3 and r4 each lose one replica of three: each still has a majority, and r3 elects a new leader on node 2 or node 4.',
      ],
      remove: ['n'],
      add: cluster(),
      active: ['n1-r1', 'n2-r2', 'n3-r3', 'n4-r4'],
      metrics: { route: 'by key' },
    },
    {
      label: 'One engine',
      kind: 'how',
      title: 'One engine and one connection per node',
      body: [
        'All replicas on a node share <b>one LSM engine</b> and one write-ahead log, so one fsync can cover many ranges. Data keys are not prefixed by range: a split must never rewrite data.',
        'Raft messages of all ranges going to the same peer are <b>batched into one frame</b>. With thousands of ranges, that is the difference between one RPC per tick per peer and thousands.',
      ],
      clear: true,
      add: [
        zone('zn', 40, 40, 400, 400, 'node 1', { tone: 'slate' }),
        node('r1', 120, 120, 'r1', { sub: 'leader', tone: 'blue', w: 100 }),
        node('r2', 240, 120, 'r2', { sub: 'follower', tone: 'green', w: 100 }),
        node('r4', 360, 120, 'r4', { sub: 'follower', tone: 'violet', w: 100 }),
        disk('eng', 240, 300, 'one LSM engine', { sub: 'one WAL · one fsync', tone: 'amber', w: 170, h: 80 }),
        edge('e1', 'r1', 'eng', { tone: 'amber' }),
        edge('e2', 'r2', 'eng', { tone: 'amber' }),
        edge('e4', 'r4', 'eng', { tone: 'amber' }),
        node('peer', 650, 120, 'node 2', { tone: 'slate', w: 120 }),
        edge('fr', 'r4', 'peer', { label: 'one frame: r1 + r2 msgs', tone: 'violet' }),
        rows('kl', 470, 260, 300, [
          { c: ["0x01 'H' r1", 'Raft state'], tone: 'violet' },
          { c: ["0x01 'L' r1 42", 'Raft log'], tone: 'violet' },
          { c: ['0x02 kiwi', 'user data'], tone: 'green' },
        ], { title: 'keys in the shared engine', cols: [1.2, 1] }),
      ],
      active: ['fr', 'e1', 'e2', 'e4'],
    },
    {
      label: 'PD',
      kind: 'how',
      title: 'The placement driver watches and suggests',
      body: [
        'The <b>placement driver</b> (PD) is three more processes running their own Raft group. Its only replicated state is a counter that hands out range ids. Everything else, the directory of ranges and leaders, is <b>rebuilt from heartbeats</b>.',
        'Every leader reports its ranges each interval. The PD\'s scheduler answers with <b>operators</b>: split this range, add a replica there, move that leader to balance the load.',
      ],
      clear: true,
      add: [
        cells('ks', 60, 60, [SEG('−∞ … "g"', 'r1'), SEG('"g" … "n"', 'r2'), SEG('"n" … "t"', 'r3'), SEG('"t" … +∞', 'r4')]),
        ...cluster(),
        node('pd', 400, 425, 'placement driver ×3', { sub: 'directory · ids · scheduler', tone: 'violet', w: 220 }),
        edge('h1', 'z-n1', 'pd', { tone: 'violet', label: 'heartbeat' }),
        edge('h4', 'z-n4', 'pd', { tone: 'violet', label: 'operator', dir: 'back' }),
      ],
      active: ['h1', 'h4'],
      metrics: { route: 'PD directory' },
    },
    {
      label: 'Find a key',
      kind: 'how',
      title: 'Finding a key: the range cache',
      body: [
        'A client keeps a <b>range cache</b>: start key → range descriptor and leader. For "kiwi" it finds range r2 and its leader on node 2, and sends the request straight there.',
        'On a cache miss it asks the PD once (<code>Locate</code>) and remembers the answer. Most requests never touch the PD.',
      ],
      remove: ['h1', 'h4', 'pd'],
      add: [
        node('cl', 305, 428, 'client', { sub: 'get("kiwi")', tone: 'blue', w: 140 }),
        tag('cache', 600, 425, 'cache: "g"…"n" → r2 @ node 2', { tone: 'green' }),
        edge('go', 'cl', 'z-n2', { label: 'r2, version 3', tone: 'blue' }),
      ],
      active: ['go', 'n2-r2'],
      metrics: { route: 'cache hit' },
    },
    {
      label: 'Epochs',
      kind: 'rule',
      title: 'Stale routes fail loudly, then heal',
      body: [
        'Ranges split and move, so caches go stale. Every request carries the range id and its <b>version</b> (bumped by each split). A node answers with a typed error, and the client knows exactly what to do:',
      ],
      clear: true,
      add: [
        rows('err', 90, 80, 620, [
          { c: ['NotLeader + address', 'another replica leads', 'retry there at once'], tone: 'amber' },
          { c: ['NotLeader, no address', 'election or node down', 'try the next replica'], tone: 'amber' },
          { c: ['EpochMismatch', 'the range split or changed', 'drop cache entry, ask PD'], tone: 'red' },
          { c: ['RangeNotFound', 'no replica here any more', 'drop cache entry, ask PD'], tone: 'red' },
        ], { title: 'answer · meaning · client does', cols: [1.2, 1.3, 1.4], rh: 36 }),
      ],
      after: ['A scan walks the ranges in key order and clips each request to the range\'s span, so a split in the middle of a scan costs one retry, never a wrong answer.'],
      metrics: { route: 'self-healing' },
    },
    {
      label: 'Never trusted',
      kind: 'idea',
      title: 'The placement driver is never trusted for safety',
      body: [
        'The PD\'s directory can be stale, and after a PD failover the new leader starts with an empty one. That is fine, because <b>every operator is only a suggestion</b>.',
        'The range\'s own leader checks it and turns it into a Raft proposal. A version check makes stale splits harmless, the Raft library refuses unsafe membership changes, and a stale directory costs a client one retry.',
      ],
      callout: { kind: 'interview', text: 'Keep the source of truth where the data is. Each range descriptor is replicated by its own group, so the PD can be wrong, slow or rebuilding without ever breaking safety.' },
      clear: true,
      add: [
        node('pd', 200, 160, 'PD', { sub: '"split r2 at k"', tone: 'violet', w: 150 }),
        node('ld', 580, 160, 'r2 leader', { sub: 'checks version', tone: 'green', w: 150 }),
        edge('op', 'pd', 'ld', { label: 'suggestion', tone: 'violet', dashed: true }),
        node('log', 580, 340, 'r2 Raft log', { sub: 'Split proposal', tone: 'blue', w: 150 }),
        edge('pr', 'ld', 'log', { label: 'propose if still valid', tone: 'green' }),
        tag('st', 200, 340, 'stale operator → ignored', { tone: 'slate' }),
      ],
      active: ['op', 'pr'],
      metrics: { route: '—' },
    },
  ],
};

// a replica's log, for the split lesson
const L = (i, cmd, o = {}) => ({ v: cmd, sub: `${i}`, w: 64, tone: 'blue', ...o });

const splits = {
  id: 'splits-and-moves',
  title: 'Splitting and moving ranges',
  sub: 'Ranges grow, nodes die, load shifts. Splits and replica moves happen while clients keep writing, and nobody notices more than a retry.',
  minutes: 10,
  level: 'Advanced',
  metrics: [
    { id: 'ranges', label: 'Ranges' },
    { id: 'version', label: 'r2 version' },
    { id: 'voters', label: 'r9 voters' },
  ],
  legend: [
    { tone: 'green', text: 'r2' },
    { tone: 'pink', text: 'r9 (new)' },
    { tone: 'teal', text: 'learner' },
  ],
  learn: [
    ['Why a split is an entry in the range\'s own log', 2],
    ['The two non-obvious split rules', 4],
    ['The four steps of a replica move', 5],
    ['How a real safety bug was found at seed 231', 7],
  ],
  steps: [
    {
      label: 'Too big',
      kind: 'problem',
      title: 'A range grows too big',
      body: [
        'Range r2 now holds 4,100 keys, more than the PD\'s split threshold. The PD allocates a <b>new range id</b>, r9, unique forever, and sends r2\'s leader a split operator.',
      ],
      add: [
        cells('ks', 60, 60, [SEG('−∞ … "g"', 'r1'), SEG('"g" … "n" · 4,100 keys', 'r2', 340), SEG('"n" … +∞', 'r3')]),
        node('pd', 170, 240, 'PD', { sub: 'threshold: 4,000 keys', tone: 'violet', w: 180 }),
        node('ld', 560, 240, 'r2 leader', { tone: 'green', w: 140 }),
        edge('op', 'pd', 'ld', { label: 'split, new id r9', tone: 'violet' }),
      ],
      active: ['op'],
      metrics: { ranges: '3', version: '3', voters: '—' },
    },
    {
      label: 'Split entry',
      kind: 'how',
      title: 'A split is just another log entry',
      body: [
        'The leader picks the middle key, "k", and proposes <code>Split{ "k", r9, expected version 3 }</code> through r2\'s own Raft log. Every replica applies it <b>at the same log index</b>, in one atomic batch:',
        '<ul><li>narrow r2 to <code>["g", "k")</code> and bump its version;</li><li>write r9\'s descriptor <code>["k", "n")</code>, same replicas;</li><li>copy the client sessions to r9;</li><li>create r9\'s Raft state.</li></ul>',
        'After a crash, the split happened completely or not at all. A split whose expected version no longer matches changes nothing.',
      ],
      remove: ['pd', 'op'],
      add: [
        cells('lg', 210, 330, [L(55, 'put'), L(56, 'put'), L(57, 'Split', { tone: 'pink', s: 'hl', w: 90 }), L(58, 'put', { tone: 'green' })]),
        note('lgn', 60, 352, 'r2 log', { size: 'big' }),
        edge('pp', 'ld', 'lg', { label: 'propose', tone: 'green' }),
      ],
      update: { ks: { cells: [SEG('−∞ … "g"', 'r1'), SEG('"g" … "k"', 'r2'), SEG('"k" … "n"', 'r9'), SEG('"n" … +∞', 'r3')] } },
      active: ['lg', 'ks', 'pp'],
      metrics: { ranges: '4', version: '4' },
    },
    {
      label: 'Sessions',
      kind: 'rule',
      title: 'Why client sessions are copied',
      body: [
        'Remember the request ids that stop duplicate writes (lesson 5)? A write to "m" applied by r2 <b>before</b> the split might be retried <b>after</b> it. The retry now routes to r9.',
        'If r9 did not have r2\'s session records, it would apply the write a second time.',
      ],
      callout: { kind: 'bug', title: 'Planted bug S1', text: 'Splits that skip copying sessions: seed 2 finds a write that took effect twice, once in r2 and once in r9.' },
      remove: ['lg', 'lgn', 'ld', 'pp'],
      add: [
        rows('s2', 90, 200, 270, [{ c: ['A seq 7', 'OK'] }, { c: ['B seq 3', 'OK'] }], { title: 'r2 sessions', tone: 'green', cols: [1, 0.6] }),
        rows('s9', 450, 200, 270, [{ c: ['A seq 7', 'OK'], s: 'new', tone: 'pink' }, { c: ['B seq 3', 'OK'], s: 'new', tone: 'pink' }], { title: 'r9 sessions (copied)', tone: 'pink', cols: [1, 0.6] }),
        edge('cp', 's2', 's9', { label: 'copy', tone: 'pink' }),
        tag('rt', 585, 340, 'retry A#7 → r9: "seen it"', { tone: 'green' }),
      ],
      active: ['cp', 'rt'],
    },
    {
      label: 'Index 5',
      kind: 'rule',
      title: 'Why the new range starts at log index 5',
      body: [
        'A replica that has not applied the split yet can receive messages for r9 and create it empty. An empty log "matches" index 0, so a leader whose log also started at 0 would happily send entries 1, 2, 3, and the empty replica would apply them to <b>no data</b>.',
        'So r9 starts with a snapshot at index 5: the consistency check at index 5 fails on the empty replica, and the leader sends a <b>snapshot</b> instead. CockroachDB uses the same trick with index 10.',
      ],
      clear: true,
      add: [
        note('l1', 60, 130, 'r9 leader', { size: 'big' }),
        cells('c1', 200, 106, [{ v: 'snapshot @5', w: 140, tone: 'pink' }, L(6, 'put', { tone: 'pink' }), L(7, 'put', { tone: 'pink' })]),
        note('l2', 60, 300, 'empty replica', { size: 'big' }),
        cells('c2', 200, 276, [{ v: 'nothing', w: 140, tone: 'slate', s: 'dim' }]),
        edge('chk', 'c1', 'c2', { label: 'prev (5, t5)? → no → send snapshot', tone: 'amber' }),
      ],
      active: ['chk'],
    },
    {
      label: 'Move',
      kind: 'how',
      title: 'Moving a replica: learner first',
      body: [
        'To move r9 from node 1 to node 4: <b>add node 4 as a learner</b>, which receives the log but cannot vote. It catches up, usually by a snapshot. Then it is <b>promoted</b> to voter.',
        'Adding it as a voter right away would give the range a voter that cannot vote usefully yet: with three of four voters needed for a majority, one more failure would stop the range.',
      ],
      clear: true,
      add: [
        node('a', 130, 200, 'node 1', { sub: 'r9 leader', tone: 'pink', w: 130, badge: 'leader' }),
        node('b', 330, 200, 'node 2', { sub: 'r9', tone: 'pink', w: 120 }),
        node('c', 510, 200, 'node 3', { sub: 'r9', tone: 'pink', w: 120 }),
        node('d', 690, 200, 'node 4', { sub: 'learner', tone: 'teal', w: 130 }),
        edge('snap', 'a', 'd', { label: '1. add learner · 2. snapshot', tone: 'teal', bend: -150 }),
        tag('p', 690, 300, '3. caught up → promote', { tone: 'green' }),
      ],
      active: ['snap', 'd'],
      metrics: { voters: '1, 2, 3 (+4 learning)' },
    },
    {
      label: 'Hand over',
      kind: 'how',
      title: 'Hand over leadership, then leave',
      body: [
        'Node 1 leads r9, and a leader that removes itself leaves the range leaderless until an election. So first it <b>transfers leadership</b>: it stops taking proposals, brings node 4 fully up to date, and sends it <code>TimeoutNow</code>.',
        'Node 4 campaigns at once, with its vote requests marked as a transfer so the others grant them. Then the new leader removes node 1. Four steps, each one committed before the next.',
      ],
      update: {
        d: { sub: 'r9 leader', tone: 'pink', badge: 'leader' },
        a: { sub: '4. removed', badge: undefined, state: 'dim' },
        snap: { label: 'TimeoutNow', tone: 'violet' },
      },
      remove: ['p'],
      active: ['snap', 'd'],
      metrics: { voters: '2, 3, 4' },
    },
    {
      label: 'Seed 231',
      kind: 'failure',
      title: 'Seed 231: a replica that came back too eager',
      body: [
        'A removed replica is destroyed, and may later be <b>added back</b>, empty. A candidate still using an old configuration counts it. To an empty replica, any candidate\'s log looks complete enough, so it voted, and helped elect a leader that <b>lacked entries it had once acknowledged</b>.',
        'Result: two different entries committed at the same index. One seed in 300 found it. The fix: the replica\'s tombstone remembers how long its log was, and a replica created again does not vote until its log is that long.',
      ],
      callout: { kind: 'know', text: 'CockroachDB solves the same problem differently: a replica that is added back gets a new replica id, so old configurations do not count it at all.' },
      clear: true,
      add: [
        node('z', 400, 110, 'node 3', { sub: 'added back · empty', tone: 'red', w: 170 }),
        node('cand', 160, 320, 'candidate', { sub: 'old config · short log', tone: 'amber', w: 170 }),
        node('o', 640, 320, 'two entries at index 40', { tone: 'red', w: 220 }),
        edge('v', 'z', 'cand', { label: 'vote (log looked fine)', tone: 'red' }),
        edge('r', 'cand', 'o', { tone: 'red' }),
        tag('fix', 400, 440, 'fix: no vote until the log is as long as before', { tone: 'green' }),
      ],
      active: ['v', 'fix'],
      metrics: { voters: '—' },
    },
    {
      label: '500 seeds',
      kind: 'proof',
      title: 'Splits and moves under fire, 500 seeds',
      body: [
        'The Phase 6 simulation runs a PD of three, four or five data nodes, and clients, under every fault, and forces a random split and a random move every 0.3 to 1.5 seconds. At the end every history must be <b>linearizable</b>, no write may take effect twice, and the ranges must <b>tile the key space</b> exactly.',
      ],
      clear: true,
      add: [
        rows('n', 150, 80, 500, [
          { c: ['operations checked', '426,071'], tone: 'blue' },
          { c: ['splits', '5,144'], tone: 'pink' },
          { c: ['membership changes', '123,400'], tone: 'teal' },
          { c: ['replicas destroyed by notices', '31,559'], tone: 'slate' },
          { c: ['power cuts (617 on the PD leader)', '2,641'], tone: 'red' },
          { c: ['partitions', '2,699'], tone: 'red' },
          { c: ['violations', '0'], tone: 'green', s: 'hl' },
        ], { title: 'the Phase 6 gate', cols: [1.8, 1], rh: 36 }),
      ],
      metrics: { ranges: '5,644 at the end', version: '—', voters: '—' },
    },
  ],
};

export default {
  id: 'scaling-out',
  num: '04',
  title: 'Scaling out',
  tone: 'blue',
  blurb: 'Ranges, Multi-Raft and a placement driver: how data spreads over machines and moves while it is being written.',
  lessons: [ranges, splits],
};
