import { node, edge, tag, zone, rows, note, bars } from '../scene.js';

const PDX = { pd1: 230, pd2: 400, pd3: 570 };
const NX = { n1: 100, n2: 250, n3: 400, n4: 550, n5: 700 };
function containers() {
  const out = [zone('docker', 20, 50, 760, 310, 'docker compose · 8 containers', { tone: 'slate' })];
  for (const [id, x] of Object.entries(PDX)) out.push(node(id, x, 125, id, { sub: id === 'pd1' ? 'PD · TSO' : 'PD', tone: 'violet', w: 120, badge: id === 'pd1' ? 'leader' : undefined }));
  for (const [id, x] of Object.entries(NX)) out.push(node(id, x, 285, id, { sub: id <= 'n3' ? 'data · SQL' : 'data', tone: 'blue', w: 118 }));
  return out;
}

const chaos = {
  id: 'chaos-in-docker',
  title: 'Chaos in Docker',
  sub: 'Simulations prove the design. Then real processes, real networks and real kill -9 prove the code.',
  minutes: 7,
  level: 'Intermediate',
  metrics: [
    { id: 'fault', label: 'Fault' },
    { id: 'money', label: 'Audit total' },
    { id: 'hist', label: 'History' },
  ],
  legend: [
    { tone: 'violet', text: 'placement driver' },
    { tone: 'blue', text: 'data node' },
    { tone: 'red', text: 'fault' },
  ],
  learn: [
    ['Why simulation is not enough', 1],
    ['What the chaos workload checks', 2],
    ['Which faults are injected, and how', 5],
    ['The result of the gate run', 7],
  ],
  steps: [
    {
      label: 'Real processes',
      kind: 'intro',
      title: 'From a simulator to real machines',
      body: [
        'The simulator runs the real logic, but not the real gRPC, the real JVM, the real disks or the real operating system. The last gate runs the <b>real binaries</b>: three placement-driver nodes and five data nodes, each in its own Docker container.',
      ],
      add: containers(),
      metrics: { fault: 'none', money: '2,000', hist: '—' },
    },
    {
      label: 'Workload',
      kind: 'how',
      title: 'A bank and some registers',
      body: [
        'Through all three SQL gateways, clients run a <b>bank</b>: transfers between accounts, and audits that must always find the opening total of 2,000.',
        'Other clients read and write single-row <b>registers</b>, recording when each operation started, ended and what it returned. Afterwards the whole history is checked for <b>linearizability</b> with the same checker the simulator uses.',
      ],
      add: [
        node('bank', 400, 430, 'bank + registers', { sub: 'transfers · audits · reads · writes', tone: 'green', w: 260 }),
        edge('g1', 'bank', 'n1', { tone: 'green' }),
        edge('g2', 'bank', 'n2', { tone: 'green' }),
        edge('g3', 'bank', 'n3', { tone: 'green' }),
      ],
      active: ['g1', 'g2', 'g3'],
      metrics: { hist: 'recording' },
    },
    {
      label: 'kill -9',
      kind: 'failure',
      title: 'kill -9, then restart',
      body: [
        'A data node, or the PD leader, is killed with <code>kill -9</code>: no goodbye, no flush. The ranges it led elect new leaders within about an election timeout, and clients retry elsewhere. Later it restarts and catches up.',
      ],
      update: { n2: { state: 'down', sub: 'kill -9' } },
      add: [tag('f', 250, 210, 'SIGKILL', { tone: 'red' })],
      active: ['f', 'g1', 'g3'],
      metrics: { fault: 'kill -9 n2', money: '2,000 ✓' },
    },
    {
      label: 'Partitions',
      kind: 'failure',
      title: 'Network partitions',
      body: [
        'With <b>iptables</b>, the suite cuts one node off, or splits the cluster into a majority and a minority. The minority side cannot elect leaders or complete ReadIndex reads, so it can serve nothing stale. The majority side carries on.',
      ],
      update: { n2: { state: undefined, sub: 'data · SQL' } },
      remove: ['f'],
      add: [
        tag('cut', 625, 200, '✂ iptables: n4, n5 cut off', { tone: 'red' }),
        zone('minor', 480, 240, 290, 100, 'minority', { tone: 'red' }),
      ],
      active: ['cut', 'minor'],
      metrics: { fault: 'partition', money: '2,000 ✓' },
    },
    {
      label: 'Slow & paused',
      kind: 'failure',
      title: 'Latency and frozen processes',
      body: [
        '<b>tc netem</b> adds 150 ± 50 ms to every packet of a node. <b>SIGSTOP</b> freezes a process mid-flight, then SIGCONT wakes it: a node that was the leader comes back still believing it leads, with timers that fire all at once.',
      ],
      remove: ['cut', 'minor'],
      add: [
        tag('lat', 400, 210, 'tc netem: +150 ± 50 ms', { tone: 'amber' }),
        tag('stop', 700, 210, 'SIGSTOP … SIGCONT', { tone: 'amber' }),
      ],
      update: { n5: { state: 'dim', sub: 'paused' } },
      active: ['lat', 'stop'],
      metrics: { fault: 'latency + pause', money: '2,000 ✓' },
    },
    {
      label: 'Clock skew',
      kind: 'failure',
      title: 'Clock skew, then a PD failover',
      body: [
        'The nastiest one: the clocks of the PD followers are pushed <b>4 to 7 seconds behind</b>, then the PD leader is killed. The timestamp oracle moves to a node whose clock is in the past.',
        'Because the new leader starts above the limit stored in Raft (lesson 11), timestamps keep going up, and no transaction can start "before" one that already committed.',
      ],
      update: { n5: { state: undefined, sub: 'data' }, pd1: { state: 'down', sub: 'kill -9', badge: undefined }, pd2: { badge: 'leader', sub: 'PD · TSO', tone: 'violet' } },
      remove: ['lat', 'stop'],
      add: [
        tag('sk2', 400, 60, 'clock −5.2 s', { tone: 'red' }),
        tag('sk3', 570, 60, 'clock −6.8 s', { tone: 'red' }),
      ],
      active: ['pd2', 'sk2'],
      metrics: { fault: 'skew + PD failover', money: '2,000 ✓' },
    },
    {
      label: 'Result',
      kind: 'result',
      title: 'The gate run: 180 seconds, 10 faults, nothing lost',
      body: [
        'The recorded gate run, 180 seconds with seed 1, injected 10 faults, including two PD-leader kills while the followers\' clocks were 4 to 7 seconds behind.',
        '<ul><li><b>1,111</b> transfers committed;</li><li>all <b>203</b> audits and the final one found exactly <b>2,000</b>;</li><li>the <b>2,096-operation</b> register history is linearizable.</li></ul>',
      ],
      update: { pd1: { state: undefined, sub: 'PD' } },
      remove: ['sk2', 'sk3'],
      add: [tag('pass', 400, 30, 'PASS · 203 audits = 2,000 · linearizable', { tone: 'green' })],
      active: ['pass'],
      shot: { src: 'assets/shots/09-chaos-test.png', cap: 'The chaos gate run: faults on the left, the verdict at the bottom' },
      metrics: { fault: '10 injected', money: '2,000 every time', hist: 'linearizable ✓' },
    },
  ],
};

const bench = {
  id: 'measuring-honestly',
  title: 'Measuring honestly',
  sub: 'Benchmarks on one laptop, every optimization switchable off and on, and dashboards to watch the cluster live.',
  minutes: 8,
  level: 'Beginner',
  metrics: [{ id: 'what', label: 'Looking at' }],
  legend: [
    { tone: 'green', text: 'on' },
    { tone: 'slate', text: 'off' },
  ],
  learn: [
    ['Why fsync sets the speed limit', 1],
    ['What each optimization is worth', 3],
    ['The benchmark mistake: measuring a queue', 4],
    ['How fast the cluster recovers from kill -9', 5],
    ['What Prometheus, Grafana and /debug show', 7],
  ],
  steps: [
    {
      label: 'The budget',
      kind: 'idea',
      title: 'The fsync is the budget',
      body: [
        'Every number here comes from one laptop: 8 cores, 7.7 GB of RAM, an NVMe SSD, Windows 11, Java 25. All processes share those cores and that disk, so "3 nodes" measures the cost of coordination, not scale-out.',
        'On this disk an fsync costs about <b>2 ms</b>, and a write is fsynced twice on each replica: in the Raft log, and when it is applied. Write throughput is bounded by the disk; dropping the second fsync is the first item for later.',
      ],
      add: [
        node('w', 140, 200, 'one write', { tone: 'blue', w: 130 }),
        node('r', 400, 200, 'each replica', { sub: '× 3', tone: 'slate', w: 140 }),
        node('f', 660, 120, 'fsync: Raft log', { sub: '≈ 2 ms', tone: 'amber', w: 170 }),
        node('g', 660, 280, 'fsync: apply', { sub: '≈ 2 ms', tone: 'amber', w: 170 }),
        edge('a', 'w', 'r', { tone: 'blue' }),
        edge('b', 'r', 'f', { tone: 'amber' }),
        edge('c', 'r', 'g', { tone: 'amber' }),
      ],
      active: ['b', 'c'],
      metrics: { what: 'the cost of a write' },
    },
    {
      label: 'KV',
      kind: 'result',
      title: 'Key-value throughput, YCSB',
      body: [
        'Reads get slower as nodes are added, because on one machine every ReadIndex read needs a heartbeat round and more processes compete for the same CPUs. Writes stay near the disk\'s limit at any size.',
      ],
      clear: true,
      add: [
        note('h', 70, 80, 'YCSB-C (reads only), ops/s', { size: 'big' }),
        bars('b', 70, 110, 660, [
          { label: '1 data node', value: 5696, text: '5,696', tone: 'blue' },
          { label: '3 data nodes', value: 4267, text: '4,267', tone: 'blue' },
          { label: '5 data nodes', value: 2186, text: '2,186', tone: 'blue' },
        ], { gap: 44 }),
        note('h2', 70, 280, 'YCSB-A (50% updates), ops/s, 32 clients', { size: 'big' }),
        bars('b2', 70, 310, 660, [
          { label: '1 data node', value: 544, text: '544', tone: 'amber' },
          { label: '3 data nodes', value: 477, text: '477', tone: 'amber' },
          { label: '5 data nodes', value: 410, text: '410', tone: 'amber' },
        ], { gap: 44 }),
      ],
      shot: { src: 'assets/shots/bench-kv-throughput.png', cap: 'KV YCSB throughput by cluster size' },
      metrics: { what: 'KV throughput' },
    },
    {
      label: 'Ablation',
      kind: 'result',
      title: 'What each optimization is worth',
      body: [
        'Every optimization has a switch, <code>--tune raft.batch=off,tso.batch=off,…</code>, so each one can be measured <b>off and on</b> on the same cluster.',
        'The surprise: Raft batching buys nothing here. When the fsync dominates, fewer messages do not help; grouping fsyncs and keeping requests in flight do.',
      ],
      clear: true,
      add: [
        note('h', 70, 80, 'speed-up from each optimization', { size: 'big' }),
        bars('b', 70, 120, 660, [
          { label: 'TSO batching', value: 10.33, text: '10.3×', tone: 'green' },
          { label: 'pushdown', value: 1.82, text: '1.8×', tone: 'green' },
          { label: 'WAL group commit', value: 1.25, text: '1.25×', tone: 'green' },
          { label: 'Raft pipelining', value: 1.14, text: '1.14×', tone: 'green' },
          { label: 'Raft batching', value: 0.98, text: 'none', tone: 'slate' },
        ], { gap: 50, max: 11 }),
      ],
      shot: { src: 'assets/shots/bench-ablation.png', cap: 'Each optimization, off and on' },
      metrics: { what: 'ablations' },
    },
    {
      label: 'A queue',
      kind: 'failure',
      title: 'My first benchmark measured a queue',
      body: [
        'The first latency benchmark offered <b>more load than the cluster could handle</b>. Requests piled up in a queue, and the latencies measured how long they waited in it, not how fast the system was. The numbers grew with the test\'s length.',
        'The fix: an <b>open-loop</b> load at a fixed rate the cluster can sustain, 200 operations a second, with latency measured from when each request <b>should</b> have been sent.',
      ],
      clear: true,
      add: [
        rows('l', 120, 110, 560, [
          { c: ['1 data node', '13 ms', '54 ms'], tone: 'blue' },
          { c: ['3 data nodes', '17 ms', '67 ms'], tone: 'blue' },
          { c: ['5 data nodes', '17 ms', '56 ms'], tone: 'blue' },
        ], { title: 'YCSB-A at a fixed 200 ops/s · p50 · p99', cols: [1.4, 1, 1], rh: 38 }),
        note('n', 120, 300, 'Latency at a fixed load grows little from 1 to 5 nodes.', { tone: 'green' }),
      ],
      shot: { src: 'assets/shots/bench-kv-latency.png', cap: 'KV latency at a fixed load' },
      metrics: { what: 'latency, measured right' },
    },
    {
      label: 'Recovery',
      kind: 'result',
      title: 'Recovering from kill -9 in about a second',
      body: [
        'With writes at 150 a second, the node leading the most ranges is killed. Throughput stays below half for <b>0.9 s</b> and is back to 90% after <b>1.1 s</b>, about Raft\'s election timeout.',
        'The slowest single write took 4.8 s: requests already sent to the dead node wait for their deadline before the client retries them elsewhere.',
      ],
      clear: true,
      add: [
        note('h', 70, 100, 'write throughput around the kill', { size: 'big' }),
        bars('b', 70, 140, 660, [
          { label: 'before', value: 150, text: '150 /s', tone: 'green' },
          { label: 'first 0.9 s', value: 60, text: '< 50%', tone: 'red' },
          { label: 'after 1.1 s', value: 136, text: '≥ 90%', tone: 'green' },
        ], { gap: 56 }),
      ],
      shot: { src: 'assets/shots/bench-recovery.png', cap: 'Write throughput across a kill -9 of a leader' },
      metrics: { what: 'failover' },
    },
    {
      label: 'Dashboards',
      kind: 'how',
      title: 'Metrics on every node, a dashboard for the cluster',
      body: [
        'Every node serves Prometheus metrics at <code>/metrics</code>: Raft proposals, elections and leaderships, commit latency, fsyncs and writes per fsync, compaction, transaction commits and conflicts, SQL statements and latency.',
        'The Docker cluster comes with Prometheus scraping all eight nodes every 2 seconds, and a <b>Grafana</b> dashboard. Run the chaos suite with it open, and you can watch leaders move and elections spike when a node dies.',
      ],
      clear: true,
      add: [
        node('nodes', 140, 220, '8 nodes', { sub: '/metrics', tone: 'blue', w: 140 }),
        node('prom', 400, 220, 'Prometheus', { sub: 'scrape every 2 s', tone: 'amber', w: 160 }),
        node('graf', 660, 220, 'Grafana', { sub: 'DistDB dashboard', tone: 'green', w: 160 }),
        edge('a', 'prom', 'nodes', { tone: 'amber', label: 'scrape' }),
        edge('b', 'graf', 'prom', { tone: 'green', label: 'query' }),
      ],
      active: ['a', 'b'],
      shot: { src: 'assets/shots/10-grafana.png', cap: 'The Grafana dashboard of the Docker cluster' },
      metrics: { what: 'observability' },
    },
    {
      label: '/debug',
      kind: 'how',
      title: 'A page per node, and logs you can grep',
      body: [
        'Each node also serves a human page at <code>/debug</code>: its state and every range on it, with role, term, leader, commit and applied indexes, and voters.',
        'Logs are one <code>key=value</code> event per line, so <code>grep \'range=2 \'</code> tells one range\'s story across every node\'s log.',
      ],
      code: 'ts=2026-11-13T07:45:23.349Z level=info proc=node-1\n  component=kv.Store event="raft role changed"\n  node=1 range=2 role=candidate term=7 leader=0',
      clear: true,
      add: [
        rows('dbg', 90, 100, 620, [
          { c: ['r1', 'leader', 'term 4', 'commit 812', 'voters 1,2,3'], tone: 'violet' },
          { c: ['r2', 'follower', 'term 7', 'commit 455', 'voters 1,2,4'], tone: 'slate' },
          { c: ['r4', 'follower', 'term 3', 'commit 120', 'voters 1,3,4'], tone: 'slate' },
        ], { title: 'node 1 · /debug', cols: [0.4, 0.9, 0.7, 1, 1.1], rh: 36 }),
      ],
      shot: { src: 'assets/shots/13-node-debug-page.png', cap: 'A data node\'s /debug page' },
      metrics: { what: 'one node, up close' },
    },
    {
      label: 'What\'s next',
      kind: 'recap',
      title: 'What is deliberately not built yet',
      body: [
        'Knowing what you left out is part of the design. The next steps, each with a known reason:',
        '<ul><li><b>Batch prewrites by range:</b> a TPC-C new-order writes about 30 keys, each its own Raft write today.</li><li><b>Drop the second fsync</b> on apply: not needed for safety.</li><li><b>Leader leases</b>: reads without a heartbeat round, given bounded clock drift.</li><li><b>Range merges</b>, load-based splitting, and quiescing idle ranges.</li><li><b>Serializable isolation</b> (SSI), and joins pushed down to the ranges.</li></ul>',
      ],
      callout: { kind: 'key', title: 'Thanks for following along', text: 'Every claim in these lessons comes from DistDB\'s code, its design notes and its test runs. The code is on GitHub, and the image is on Docker Hub: docker run --rm -it ayoubhamoudi/distdb demo.' },
      clear: true,
      add: [
        note('big', 400, 200, 'From bytes on one disk\nto a cluster that survives kill -9.', { size: 'big', anchor: 'middle' }),
      ],
      metrics: { what: 'the road ahead' },
    },
  ],
};

export default {
  id: 'proving-it',
  num: '07',
  title: 'Proving it',
  tone: 'red',
  blurb: 'Real binaries under real faults, honest benchmarks, and the dashboards to watch it all happen.',
  lessons: [chaos, bench],
};
