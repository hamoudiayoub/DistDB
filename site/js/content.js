import { node, edge, zone } from './scene.js';
import m1 from './content/m1-tour.js';
import m2 from './content/m2-machine.js';
import m3 from './content/m3-raft.js';
import m4 from './content/m4-scale.js';
import m5 from './content/m5-txn.js';
import m6 from './content/m6-sql.js';
import m7 from './content/m7-proof.js';

export const MODULES = [m1, m2, m3, m4, m5, m6, m7];
export const LESSONS = MODULES.flatMap((m) => m.lessons);

// The home page: four numbers, and an architecture diagram that cycles through a request.
const base = [
  node('psql', 92, 240, 'psql', { sub: 'or JDBC', tone: 'slate', w: 110 }),
  zone('cl', 190, 30, 595, 425, 'a DistDB cluster', { tone: 'slate' }),
  node('gw', 320, 240, 'SQL gateway', { sub: 'any data node', tone: 'green', w: 150 }),
  node('pd', 620, 100, 'placement driver', { sub: 'TSO · directory · ×3', tone: 'violet', w: 190 }),
  node('n1', 600, 260, 'range r7', { sub: 'leader', tone: 'blue', w: 130, badge: 'leader' }),
  node('n2', 480, 390, 'replica', { sub: 'node 2', tone: 'slate', w: 120 }),
  node('n3', 700, 390, 'replica', { sub: 'node 5', tone: 'slate', w: 120 }),
  edge('a', 'psql', 'gw', { tone: 'blue', label: 'SQL' }),
  edge('b', 'gw', 'pd', { tone: 'violet', label: 'timestamps', dir: 'both' }),
  edge('c', 'gw', 'n1', { tone: 'blue', label: 'reads · prewrites', dir: 'both' }),
  edge('d', 'n1', 'n2', { tone: 'violet', label: 'Raft' }),
  edge('e', 'n1', 'n3', { tone: 'violet' }),
];
export const HERO = {
  stats: [
    { value: '5,000', text: 'Raft simulation seeds with power cuts and partitions, no violation', tone: 'violet' },
    { value: '2,000', text: 'bank simulations with clients killed mid-commit, every audit exact', tone: 'pink' },
    { value: '11×', text: 'write throughput from group commit in the storage engine', tone: 'amber' },
    { value: '32×', text: 'faster aggregates by running them on the ranges', tone: 'green' },
  ],
  steps: [
    { add: base, active: ['a', 'gw'] },
    { active: ['b', 'pd'] },
    { active: ['c', 'n1'] },
    { active: ['d', 'e', 'n2', 'n3'] },
    { active: ['c', 'a'] },
  ],
};

export const GLOSSARY = [
  { term: 'Transaction', aka: 'txn', def: 'A group of reads and writes that happens as one: all of it, or none of it. A bank transfer is the classic example: the debit and the credit must both happen, or neither.', see: ['percolator', 'life-of-a-query'] },
  { term: 'ACID', def: 'Atomicity (all or nothing), Consistency (rules hold), Isolation (concurrent transactions do not see each other\'s half-done work) and Durability (committed means it survives a crash).', see: ['percolator', 'surviving-crashes'] },
  { term: 'Snapshot isolation', aka: 'SI', def: 'Every transaction reads the database as it was at its start time, and two concurrent transactions cannot both change the same key. It is what PostgreSQL calls REPEATABLE READ. It still allows write skew.', see: ['percolator', 'locks-and-cleanup'] },
  { term: 'MVCC', aka: 'multi-version concurrency control', def: 'Keeping several versions of each value, each stamped with the time it was written, so a reader can read the version that matches its snapshot while writers add newer ones. Readers never block writers.', see: ['percolator', 'lsm-engine'] },
  { term: 'Timestamp oracle', aka: 'TSO', def: 'The single source of timestamps for the cluster, running on the placement driver\'s leader. Timestamps only go up, even when the leader fails over to a machine whose clock is behind.', see: ['timestamp-oracle'] },
  { term: 'Percolator', def: 'A way to commit transactions across many machines without a coordinator, published by Google in 2010 and used by TiDB. Locks live in the data, and one key, the primary, decides each transaction\'s fate.', see: ['percolator', 'locks-and-cleanup'] },
  { term: 'Primary key (Percolator)', aka: 'primary lock', def: 'The one key of a transaction whose commit record decides whether the whole transaction committed. Every other lock of the transaction points to it.', see: ['percolator'] },
  { term: 'Prewrite', def: 'The first phase of a Percolator commit: write each new value together with a lock, after checking that nobody else locked or changed the key since the transaction\'s snapshot.', see: ['percolator'] },
  { term: 'Commit point', def: 'The single moment a transaction becomes real. In Percolator it is the write of the primary key\'s commit record. Before it, anyone may roll the transaction back; after it, anyone who finds a leftover lock rolls it forward.', see: ['percolator', 'locks-and-cleanup'] },
  { term: 'Lock resolution', aka: 'CheckTxnStatus', def: 'What a reader does when it meets a lock: ask the transaction\'s primary key whether it committed, then roll the lock forward, roll it back, or wait.', see: ['locks-and-cleanup'] },
  { term: 'Write skew', def: 'An anomaly snapshot isolation allows: two transactions each read the same data, then write different keys, and together break a rule neither broke alone. Serializable isolation forbids it.', see: ['locks-and-cleanup', 'online-schema-changes'] },
  { term: 'Safe point', aka: 'GC', def: 'The time below which old versions may be deleted. DistDB sets it only after resolving every older lock, so a commit record that someone still needs is never deleted.', see: ['locks-and-cleanup'] },
  { term: 'Raft', def: 'A consensus algorithm: a way for a group of machines to agree on one ordered log of commands, as long as a majority of them is alive and can talk. Every range of DistDB, and its placement driver, is a Raft group.', see: ['raft-election', 'raft-log'] },
  { term: 'Term', def: 'Raft\'s logical clock: a number that goes up with every election. Each term has at most one leader, and a message from an older term is ignored.', see: ['raft-election'] },
  { term: 'Leader, follower, candidate', def: 'The three roles of a Raft node. The leader orders all writes; followers copy its log; a follower that stops hearing from the leader becomes a candidate and asks for votes.', see: ['raft-election'] },
  { term: 'Majority', aka: 'quorum', def: 'More than half of a group: 2 of 3, or 3 of 5. Any two majorities share at least one member, which is why a decision made by a majority cannot be contradicted by another majority.', see: ['raft-log'] },
  { term: 'Committed (Raft)', def: 'A log entry stored on a majority of the group\'s disks, in the leader\'s current term. Once committed, every future leader is guaranteed to have it.', see: ['raft-log'] },
  { term: 'ReadIndex', def: 'How a Raft leader serves a read that cannot be stale: it confirms with a majority that it is still the leader, then answers once it has applied everything committed before the read arrived.', see: ['raft-log'] },
  { term: 'Pre-vote', def: 'Before starting an election, a node asks whether others would vote for it, without raising its term. A node cut off by a partition then cannot disrupt a healthy leader when it comes back.', see: ['raft-election'] },
  { term: 'Learner', def: 'A replica that receives the Raft log but does not vote. New replicas join as learners and are promoted once they have caught up.', see: ['splits-and-moves', 'raft-log'] },
  { term: 'Linearizability', def: 'The strongest single-key guarantee: every operation appears to happen at one instant between its start and its end, so the system behaves like one copy of the data. DistDB\'s simulations check every recorded history for it.', see: ['safe-retries', 'chaos-in-docker'] },
  { term: 'Range', def: 'A contiguous slice of the sorted key space, like all keys from "g" up to "n". Each range is replicated by its own Raft group, and ranges split as they grow.', see: ['ranges-and-multi-raft'] },
  { term: 'Multi-Raft', def: 'Running many independent Raft groups, one per range, on the same set of machines, sharing disks and network connections. It is how TiKV and CockroachDB scale.', see: ['ranges-and-multi-raft'] },
  { term: 'Placement driver', aka: 'PD', def: 'DistDB\'s cluster brain: three nodes running their own Raft group, holding the timestamp oracle and the directory of ranges, and suggesting splits and moves. It is never trusted for safety.', see: ['ranges-and-multi-raft', 'timestamp-oracle'] },
  { term: 'Epoch', aka: 'range version', def: 'Two counters on each range, bumped when its span changes (a split) or its replicas change. Requests carry the version they were routed with, so a stale route is detected instead of silently obeyed.', see: ['ranges-and-multi-raft'] },
  { term: 'Split', def: 'Cutting one range in two at a key. In DistDB a split is an entry in the range\'s own Raft log, applied atomically at the same index by every replica.', see: ['splits-and-moves'] },
  { term: 'LSM tree', aka: 'log-structured merge tree', def: 'A storage engine that never updates in place: writes go to a log and a sorted in-memory table, which is written out as immutable sorted files and merged in the background. Used by RocksDB, LevelDB and DistDB.', see: ['lsm-engine'] },
  { term: 'Write-ahead log', aka: 'WAL', def: 'An append-only file where every change is recorded and fsynced before it is applied, so it can be replayed after a crash.', see: ['lsm-engine', 'surviving-crashes'] },
  { term: 'Memtable', def: 'The sorted in-memory table of an LSM tree that receives new writes. When full, it is frozen and written to disk as an SSTable.', see: ['lsm-engine'] },
  { term: 'SSTable', aka: 'sorted string table', def: 'An immutable file of sorted key-value pairs, in blocks, with an index and a bloom filter. Once written, it never changes.', see: ['lsm-engine'] },
  { term: 'Compaction', def: 'Merging SSTables into fewer, larger ones, dropping versions nobody can read any more. It keeps reads fast and reclaims space.', see: ['lsm-engine'] },
  { term: 'Bloom filter', def: 'A tiny structure that answers "is this key in the file?" with "definitely not" or "maybe". It lets a read skip most files without touching the disk.', see: ['lsm-engine'] },
  { term: 'Tombstone', def: 'A marker written to delete a key in a system where files never change. Reads that meet it first know the key is gone.', see: ['lsm-engine'] },
  { term: 'fsync', def: 'The system call that forces written data from the operating system\'s memory onto the disk. Until it returns, a power cut can lose or tear the data. About 2 ms on the laptop DistDB was measured on.', see: ['surviving-crashes', 'measuring-honestly'] },
  { term: 'Group commit', def: 'Letting many concurrent writers share one fsync: the first writer in line writes everyone\'s batches and syncs once. In DistDB\'s engine it gave 11 times the throughput.', see: ['surviving-crashes'] },
  { term: 'Idempotent', aka: 'request id', def: 'Safe to repeat: doing it twice has the same effect as once. DistDB makes writes idempotent by tagging each with a request id and remembering the answer.', see: ['safe-retries'] },
  { term: 'Unknown outcome', def: 'A write whose fate the client cannot know: an attempt may have reached the disk, but no answer came back. DistDB reports it honestly (CLI exit 4, SQLSTATE 40003) instead of guessing.', see: ['safe-retries'] },
  { term: 'Gateway', def: 'The node that receives a SQL statement from a client. Any data node can be the gateway; it plans the statement and fetches data from wherever it lives.', see: ['life-of-a-query', 'pushdown'] },
  { term: 'pgwire', aka: 'PostgreSQL wire protocol', def: 'The network protocol PostgreSQL clients speak. Because DistDB speaks it too, psql, JDBC and other PostgreSQL drivers connect to it unchanged.', see: ['from-sql-to-keys'] },
  { term: 'Volcano iterator', def: 'The classic way to execute a query plan: every operator has open, next and close, and pulls one row at a time from the operator below it.', see: ['from-sql-to-keys'] },
  { term: 'Fence', def: 'DistDB\'s tool for safe schema changes: raise every range\'s transaction floor to a timestamp and resolve every older lock, so no transaction that started with the old schema can still commit.', see: ['online-schema-changes'] },
  { term: 'Pushdown', aka: 'coprocessor', def: 'Running filters, projections and partial aggregates on the ranges, next to the data, and sending the gateway only the results.', see: ['pushdown'] },
  { term: 'Fragment', def: 'The small serialized program a gateway sends to each range for pushdown: a table descriptor, a filter, the columns to keep, an optional partial aggregate and limit.', see: ['pushdown'] },
  { term: 'Cost-based optimizer', def: 'A planner that estimates how many rows each step produces and how much each plan costs, and picks the cheapest, instead of following fixed rules or the order the query was written in.', see: ['cost-based-optimizer'] },
  { term: 'HyperLogLog', def: 'An algorithm that estimates how many distinct values a column has using a few kilobytes, from the longest runs of leading zeros in hashed values. About 1.6% error in DistDB.', see: ['cost-based-optimizer'] },
  { term: 'Equi-depth histogram', def: 'A histogram whose buckets each hold the same number of rows, so dense value ranges get narrow buckets. Used to estimate what fraction of rows a filter keeps.', see: ['cost-based-optimizer'] },
  { term: 'Deterministic simulation', def: 'Running a whole cluster in one thread with fake clocks, network and disks driven by one random seed, so any failure can be replayed exactly. Popularized by FoundationDB.', see: ['deterministic-simulation'] },
  { term: 'Mutation testing', def: 'Putting a known bug into the code on purpose to check that some test catches it. It tests the tests.', see: ['deterministic-simulation', 'cost-based-optimizer'] },
  { term: 'Chaos testing', def: 'Injecting real failures, killed processes, network partitions, latency, clock skew, into a running system while checking that it stays correct.', see: ['chaos-in-docker'] },
  { term: 'Open-loop benchmark', def: 'A load test that sends requests at a fixed rate regardless of how fast answers come back, so latency is measured honestly instead of hiding in a queue.', see: ['measuring-honestly'] },
].sort((a, b) => a.term.localeCompare(b.term));
