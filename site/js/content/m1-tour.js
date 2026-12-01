import { node, edge, tag, zone, note } from '../scene.js';

const tour = {
  id: 'life-of-a-query',
  title: 'The life of a query',
  sub: 'Follow one UPDATE from psql to the disks of three machines, and meet every layer of DistDB on the way.',
  minutes: 8,
  level: 'Beginner',
  metrics: [
    { id: 'layer', label: 'Layer' },
    { id: 'where', label: 'Where' },
    { id: 'txn', label: 'Transaction' },
  ],
  legend: [
    { tone: 'blue', text: 'request' },
    { tone: 'green', text: 'answer' },
    { tone: 'violet', text: 'consensus' },
  ],
  learn: [
    ['What a distributed SQL database is made of', 1],
    ['Why any node can answer a query', 2],
    ['Where timestamps and the directory live', 4],
    ['How a key finds its range and its leader', 5],
    ['What happens on COMMIT, across three machines', 7],
  ],
  steps: [
    {
      label: 'One statement',
      kind: 'intro',
      title: 'One statement, many machines',
      body: [
        'DistDB is a cluster of machines that behaves like <b>one PostgreSQL database</b>. Data is spread over all of them, every piece is copied three times, and any machine can die without losing a committed write.',
        'To see how, we follow a single statement: take 30 from account 1. You type it into <code>psql</code>, the ordinary PostgreSQL client, and press Enter.',
      ],
      callout: { kind: 'key', text: 'Every lesson in this course zooms into one of the boxes you are about to see. This tour shows how they fit together.' },
      add: [
        node('psql', 95, 300, 'psql', { sub: 'your laptop', tone: 'slate', w: 120 }),
        note('sql', 34, 172, 'UPDATE accounts\nSET balance =\n  balance - 30\nWHERE id = 1;', { tone: 'blue' }),
      ],
      active: ['psql'],
      metrics: { layer: 'client', where: 'your laptop', txn: 'none yet' },
    },
    {
      label: 'Any node',
      kind: 'how',
      title: 'Any node is a front door',
      body: [
        'psql connects to <b>any data node</b>. They all speak PostgreSQL\'s wire protocol, so psql, JDBC and every PostgreSQL driver work without knowing they are talking to something else.',
        'The node that receives the statement is called the <b>gateway</b> for it. It owns no special data: it plans the statement and fetches whatever it needs from the rest of the cluster.',
      ],
      add: [
        zone('gwz', 205, 40, 200, 382, 'node 1 · gateway', { tone: 'teal' }),
        node('gw', 305, 110, 'SQL layer', { sub: 'parse · plan · run', tone: 'green', w: 150 }),
        edge('e-in', 'psql', 'gw', { label: 'pgwire', tone: 'blue' }),
      ],
      active: ['e-in', 'gw'],
      metrics: { layer: 'pgwire', where: 'node 1' },
    },
    {
      label: 'Plan',
      kind: 'how',
      title: 'Parse, bind and plan',
      body: [
        'The SQL layer turns the text into a tree, checks names and types against the catalog, and picks a plan.',
        'Here <code>id = 1</code> names the whole primary key, so the plan is a <b>point get</b>: read exactly one key. Every row of every table is a key in one big sorted key space, like <code>/104/1/1</code>: table 104, its primary index, id 1.',
      ],
      callout: { kind: 'know', text: 'Without the WHERE on the primary key, the plan would be a scan of a key range instead. Lesson 14 shows how tables become keys.' },
      add: [tag('plan', 305, 172, 'point get /104/1/1', { tone: 'green' })],
      active: ['gw', 'plan'],
      metrics: { layer: 'SQL planner' },
    },
    {
      label: 'Begin',
      kind: 'how',
      title: 'Begin a transaction: ask for a timestamp',
      body: [
        'Every statement runs in a <b>transaction</b>. The transaction first asks the <b>placement driver</b> (PD) for a start timestamp. The PD is a small group of three servers that hands out timestamps and keeps the cluster\'s directory.',
        'All reads in this transaction will see the database <b>exactly as it was at that timestamp</b>, even while other transactions keep writing.',
      ],
      add: [
        node('txn', 305, 230, 'Transaction', { sub: 'Percolator client', tone: 'pink', w: 150 }),
        node('pd', 560, 80, 'Placement driver', { sub: 'timestamps · directory', tone: 'violet', w: 176 }),
        edge('e-ts', 'txn', 'pd', { label: 'start_ts?', tone: 'blue', dir: 'both' }),
        tag('ts', 560, 135, 'start_ts = 1042', { tone: 'violet' }),
      ],
      active: ['e-ts', 'ts'],
      metrics: { layer: 'transactions', where: 'PD leader', txn: 'start @1042' },
    },
    {
      label: 'Find range',
      kind: 'how',
      title: 'Which machines hold this key?',
      body: [
        'The key space is cut into <b>ranges</b>, contiguous slices of keys. Each range is copied to three nodes, and the three copies form one <b>Raft group</b> with one leader.',
        'The KV client keeps a cache of where ranges live. On a miss it asks the PD, which answers: key <code>/104/1/1</code> is in range r7, on nodes 2, 4 and 5, and node 4 leads it.',
      ],
      add: [
        node('kvc', 305, 350, 'KV client', { sub: 'range cache', tone: 'blue', w: 150 }),
        edge('e-loc', 'kvc', 'pd', { label: 'locate', tone: 'blue', dashed: true, dir: 'both' }),
        zone('rz', 450, 178, 340, 290, 'range r7 · one Raft group', { tone: 'violet' }),
        node('n4', 620, 250, 'node 4', { sub: 'r7 leader', tone: 'blue', w: 124, badge: 'leader' }),
        node('n2', 530, 400, 'node 2', { sub: 'r7 follower', tone: 'slate', w: 120 }),
        node('n5', 712, 400, 'node 5', { sub: 'r7 follower', tone: 'slate', w: 120 }),
      ],
      remove: ['ts'],
      active: ['e-loc', 'rz'],
      metrics: { layer: 'KV routing', where: 'range r7' },
    },
    {
      label: 'Read',
      kind: 'how',
      title: 'Read from the leader, write into a buffer',
      body: [
        'The read goes to node 4, the range\'s leader. The leader confirms with its followers that it is still the leader, then answers from its snapshot at 1042: the balance is <b>100</b>.',
        'The new value, 70, is <b>not written yet</b>. A transaction keeps its writes in a buffer on the gateway until COMMIT, so nobody sees half of it.',
      ],
      update: { 'e-loc': { state: 'dim' }, 'e-ts': { state: 'dim' } },
      add: [
        edge('e-read', 'kvc', 'n4', { label: 'read @1042', tone: 'blue', dir: 'both' }),
        tag('val', 620, 312, 'balance = 100', { tone: 'blue' }),
      ],
      active: ['e-read', 'n4', 'val'],
      metrics: { layer: 'KV read', where: 'node 4', txn: 'writes buffered' },
    },
    {
      label: 'Replicate',
      kind: 'how',
      title: 'COMMIT: lock, and replicate through Raft',
      body: [
        'At COMMIT the transaction <b>prewrites</b>: it writes the new value together with a lock. The leader cannot just write it to its own disk, because node 4 could die a second later.',
        'So the write goes through <b>Raft</b>: the leader sends it to both followers, and it counts once a majority, 2 of 3, have <b>fsynced</b> it to their write-ahead logs.',
      ],
      remove: ['val'],
      update: { 'e-read': { state: 'dim' } },
      add: [
        edge('r-2', 'n4', 'n2', { label: 'append', tone: 'violet' }),
        edge('r-5', 'n4', 'n5', { label: 'append', tone: 'violet' }),
        tag('f2', 530, 450, 'WAL fsync ✓', { tone: 'green' }),
        tag('f5', 712, 450, 'WAL fsync ✓', { tone: 'green' }),
      ],
      active: ['r-2', 'r-5', 'f2', 'f5'],
      metrics: { layer: 'Raft + storage', where: 'nodes 2, 4, 5', txn: 'prewritten' },
    },
    {
      label: 'Commit',
      kind: 'how',
      title: 'The commit point, then the answer',
      body: [
        'Once every key is prewritten, the transaction takes a <b>commit timestamp</b> from the PD and writes one small record next to its first key. That single replicated write is the moment the transaction becomes real.',
        'The gateway answers psql: <code>UPDATE 1</code>. Behind that line: a planner, a timestamp oracle, a range directory, three replicas, two fsyncs on two machines and one commit record.',
      ],
      callout: { kind: 'key', text: 'If node 4 died after this point, another replica would become leader and still hold the write. That is the promise the rest of the course explains.' },
      update: { 'r-2': { state: 'dim' }, 'r-5': { state: 'dim' }, 'e-ts': { state: undefined, label: 'commit_ts?' }, 'e-in': { state: 'dim', label: undefined } },
      remove: ['f2', 'f5'],
      add: [
        edge('e-out', 'gw', 'psql', { label: 'UPDATE 1', tone: 'green', bend: -40, la: [172, 246] }),
        tag('cts', 560, 135, 'commit_ts = 1047', { tone: 'violet' }),
      ],
      active: ['e-ts', 'e-out', 'cts', 'psql'],
      metrics: { layer: 'done', where: 'your laptop', txn: 'committed @1047' },
    },
  ],
};

export default {
  id: 'big-picture',
  num: '01',
  title: 'The big picture',
  tone: 'teal',
  blurb: 'One UPDATE, followed from psql through every layer, to the disks of three machines.',
  lessons: [tour],
};
