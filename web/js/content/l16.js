FA.registerLevel({
  id: 16, track: 'Certification', icon: '🏆', minutes: 30,
  title: 'Final exam: Flink Engineer',
  summary: '25 mixed questions drawn from every level plus scenario questions. Pass with 80% to earn the Flink Architect badge.',
  finalExam: true, examSize: 25,
  objectives: ['Prove you can reason across architecture, parallelism, time, state, operations and Beam'],
  sections: [
    { title: 'How the exam works', html: `
<ul>
<li>25 questions: 2 random questions from each level plus scenario questions that combine topics.</li>
<li>Options and question order are shuffled on every attempt, so you cannot memorise positions.</li>
<li>Pass mark: 80%. Passing awards +500 XP.</li>
<li>Before you start: solve the <a href="#/lab">Pipeline Lab challenges</a>. They are the best practice for the scenario questions.</li>
</ul>` },
    { title: 'Quick revision sheet', html: `
<ul>
<li>Chaining = FORWARD + same parallelism + same slot sharing group + not disabled.</li>
<li>Slots needed = Σ over slot sharing groups of (max parallelism in group).</li>
<li>Edges: keyBy → HASH; parallelism change → REBALANCE; same → FORWARD.</li>
<li>Order: FIFO per (sender, receiver) channel only.</li>
<li>Key group = murmur(hashCode) % maxP; maxP default ≥ 128; never change it.</li>
<li>Watermark = max ts − bound − 1 ms; operators take the min of inputs; idle splits → withIdleness.</li>
<li>Bottleneck = first red after black. A hot key is not fixed by parallelism.</li>
<li>Aligned checkpoints are slow under backpressure → fix the bottleneck / unaligned / debloating.</li>
<li>Memory: process = Flink + metaspace + overhead; managed 0.4 and network 0.1 of Flink memory.</li>
<li>Beam: one --parallelism; GBK → HASH; --checkpointingInterval default -1; runner minor = cluster minor.</li>
</ul>` }
  ],
  quiz: [
    { q: '<b>Scenario.</b> A Beam job on Flink: Source and ParDo boxes are black, the Combine.perKey box is red, and in its SubTasks one subtask receives 8× more records than the others. Best next step?', options: ['Raise --parallelism to 64 so the extra load is spread out', 'Address the key skew: pre-combine or salt the hot key', 'Enable unaligned checkpoints so the red box stops waiting', 'Switch to processing time so the windows fire sooner'], answer: 1, explain: 'Uneven per-subtask input under HASH = skew; parallelism will not split one key. Combine.perKey can use combiner lifting to pre-combine.' },
    { q: '<b>Scenario.</b> A job needs 10 slots; the cluster has 3 TMs × 3 slots. What will you see?', options: ['It runs with 9 subtasks and starts the 10th when a slot frees up', 'It waits for slots, then fails with NoResourceAvailableException', 'The default scheduler lowers the parallelism to 9 automatically', 'It runs on all 9 slots but silently drops the 10th subtask\'s data'], answer: 1, explain: '9 < 10 slots. The default scheduler cannot shrink the job.' },
    { q: '<b>Scenario.</b> Checkpoints expire after 10 min only during peak hours; alignment duration is huge. Most effective root-cause fix?', options: ['Increase the checkpoint timeout to 1 hour so checkpoints can finish', 'Fix the backpressure bottleneck behind the slow alignment', 'Disable checkpoints during peak hours and re-enable them later', 'Lower max parallelism so there are fewer key groups to snapshot'], answer: 1, explain: 'Alignment is slow because barriers queue behind backpressured buffers. Unaligned checkpoints can help too, but the bottleneck is the root cause.' },
    { q: '<b>Scenario.</b> After deploying a new version from a savepoint, the job fails: "Cannot map checkpoint/savepoint state for operator …". The developer inserted a new map step. Likely cause?', options: ['Kafka offsets were lost because the savepoint was taken mid-transaction', 'Stateful operators had no explicit uid (or Beam step names changed), so generated IDs shifted', 'The RocksDB version in the new image cannot read the old SST files', 'Too few slots: the new map needs one more slot to restore'], answer: 1, explain: 'Stable uids (or stable Beam step names) keep the state mapping intact.' },
    { q: '<b>Scenario.</b> Windows stopped producing output after one Kafka partition went quiet overnight. Fix?', options: ['WatermarkStrategy.withIdleness (or the IO\'s idle handling)', 'Add slots so the quiet partition gets its own subtask', 'Broadcast the stream so every window sees all partitions', 'Set allowedLateness so the windows fire again in the morning'], answer: 0, explain: 'The idle partition holds back the minimum watermark.' },
    { q: '<b>Scenario.</b> You need every parallel instance of a fraud detector to know the latest rules from a tiny "rules" topic. Pattern?', options: ['keyBy on rule id and join with the events', 'Broadcast state pattern', 'GLOBAL partitioning of the rules stream', 'A side output that carries the rules'], answer: 1, explain: 'Broadcast the rules stream; keep rules in broadcast state.' },
    { q: '<b>Scenario.</b> Upstream <b><i>p</i></b>=3 → keyBy → downstream <b><i>p</i></b>=3, records of key K come from all 3 upstream subtasks. Which ordering holds at the downstream subtask that owns K?', options: ['Full per-key order, since keyBy merges the three senders by timestamp', 'Only per-sender order: K\'s records from the same upstream subtask stay in order', 'No order at all, even for records from the same sender', 'Global order across all keys on that downstream subtask'], answer: 1, explain: 'FIFO per channel only.' },
    { q: '<b>Scenario.</b> A TaskManager pod (8 GB limit) using RocksDB is OOMKilled while JVM heap is at 50%. Which settings to look at first? (select all)', type: 'multi', options: ['taskmanager.memory.jvm-overhead.*', 'state.backend.rocksdb.memory.managed (keep true) / managed memory size', 'parallelism.default', 'execution.buffer-timeout'], answer: [0, 1], explain: 'Native memory beyond the budget: RocksDB and overhead.' }
  ]
});
