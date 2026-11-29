FA.registerLevel({
  id: 10, track: 'Time & reliability', icon: '📸', minutes: 35,
  title: 'Checkpoints, savepoints & recovery',
  summary: 'Barriers, alignment, unaligned checkpoints, exactly-once vs end-to-end, savepoints, uids, restart strategies.',
  objectives: ['Explain how barriers create consistent snapshots', 'Know why backpressure slows aligned checkpoints', 'Use savepoints for upgrades and rescaling', 'Configure restart and checkpoint settings sensibly'],
  sections: [
    { title: 'How a checkpoint works', html: `
<ol>
<li>The JobMaster's checkpoint coordinator triggers checkpoint <b><i>n</i></b>; sources record their position (e.g. Kafka offsets) and inject <b>barrier <i>n</i></b> into their output streams.</li>
<li>Barriers flow <b>with the data</b>, never overtaking records (in aligned mode). The state in checkpoint <b><i>n</i></b> reflects exactly the records that came before barrier <b><i>n</i></b>.</li>
<li>An operator with several inputs <b>aligns</b>: it waits until barrier <b><i>n</i></b> has arrived on <b>all</b> inputs, then snapshots its state and forwards the barrier.</li>
<li>Every task <b>acknowledges</b> to the coordinator once its snapshot is stored. When <b>all</b> tasks have acknowledged, checkpoint <b><i>n</i></b> is <b>complete</b>; the coordinator tells the tasks, and transactional sinks commit (two-phase commit, e.g. KafkaSink EXACTLY_ONCE).</li>
</ol>
${FA.D('checkpoint-flow')}
${FA.W('barriers', {})}
<p>This is a variant of the Chandy-Lamport algorithm ("asynchronous barrier snapshotting").</p>` },
    { title: 'A barrier is a position, not a time range', html: `
<p>It is tempting to read "checkpoint every 60 s" as "checkpoint 7 covers 12:01 to 12:02". It does not. Two different clocks are involved, and neither defines what is inside a checkpoint:</p>
<ul>
<li><b>When</b> a checkpoint starts is decided by a wall-clock timer on the JobManager (<code>execution.checkpointing.interval</code>). That is the only role time plays.</li>
<li><b>What</b> it contains is decided by where the barrier sits in each stream. Barrier <b><i>n</i></b> carries its checkpoint ID, not a start or end time. Each source subtask inserts it after the last record it has read, so it marks a <b>position</b>: Kafka partition 0 at offset 1042, partition 1 at offset 877.</li>
</ul>
<p>Everything before the barrier in a stream is reflected in the snapshot; everything after it is not, and is read again from the source after a restore. Records between barrier 6 and barrier 7 are just "what happened to be read in between". Their event times can be anything: late, early or out of order.</p>
${FA.D('barrier-cut')}
<ul>
<li><b>Barriers and watermarks are independent.</b> A barrier does not close windows, fire timers or move the watermark. A window that is still open when barrier 7 passes is saved as it is (its buffered records or accumulator, plus its timers) and keeps filling after the checkpoint.</li>
<li><b>Each parallel source places its own barrier</b>, at its own offset and at a slightly different moment. Together, those positions form one <b>consistent cut</b> across the whole job: every operator's snapshot reflects exactly the records before that cut, no more and no less.</li>
<li><b>A checkpoint is the full state, not the changes since the last one.</b> Checkpoint 7 is enough on its own to restore the job. With RocksDB <i>incremental</i> checkpoints, only new files are uploaded, but checkpoint 7 still describes the complete state (it reuses files from earlier checkpoints).</li>
</ul>
${FA.C('tip', 'So what does "exactly once" rely on?', 'The source offsets and the operator state are saved for the <b>same cut</b>. After a crash, Flink restores both, so state counts each record before the cut once, and the source re-reads everything after it. That pairing works no matter how out of order the event times are.')}` },
    { title: 'Inside one checkpoint', html: `
<p>Each task's snapshot has two phases, so processing barely stops:</p>
<ul>
<li><b>Synchronous</b>: when the barrier is processed, the task briefly pauses and takes a point-in-time view of its state (a copy-on-write view for HashMap, a flush and file list for RocksDB).</li>
<li><b>Asynchronous</b>: a background thread uploads that view to checkpoint storage, while the task already processes the records after the barrier.</li>
</ul>
<p>What ends up in checkpoint storage, under <code>&lt;checkpoint-dir&gt;/&lt;job-id&gt;/chk-7/</code>:</p>
<table class="t"><tr><th>Piece</th><th>Example</th></tr>
<tr><td>Operator state</td><td>Kafka source: the split (partition) and offset per subtask</td></tr>
<tr><td>Keyed state</td><td>ValueState, open window contents, registered timers, per key group</td></tr>
<tr><td>Sink state</td><td>KafkaSink: the transaction that is pre-committed and waits for "checkpoint complete"</td></tr>
<tr><td>In-flight data</td><td>Only with unaligned checkpoints: the buffered records a barrier overtook</td></tr>
<tr><td><code>_metadata</code></td><td>Written last by the JobManager: points to all of the above. A checkpoint without it is not usable.</td></tr></table>
<p>The settings that shape the timing (all <code>execution.checkpointing.*</code>):</p>
<table class="t"><tr><th>Option</th><th>Default</th><th>Meaning</th></tr>
<tr><td><code>interval</code></td><td>none (disabled)</td><td>How often the coordinator <i>triggers</i> a checkpoint</td></tr>
<tr><td><code>min-pause</code></td><td>0</td><td>Minimum gap between the end of one checkpoint and the start of the next, so a slow checkpoint does not leave the job checkpointing non-stop</td></tr>
<tr><td><code>timeout</code></td><td>10 min</td><td>A checkpoint not complete by then is expired (failed)</td></tr>
<tr><td><code>max-concurrent-checkpoints</code></td><td>1</td><td>If a checkpoint is still running when the timer fires, the next one waits</td></tr>
<tr><td><code>tolerable-failed-checkpoints</code></td><td>0</td><td>How many consecutive failed checkpoints are allowed before the job fails over</td></tr></table>
<p>So with a 60 s interval and checkpoints that take 50 s, a new checkpoint starts roughly every 60 s. If they take 90 s, the next one starts as soon as the previous one finishes (plus <code>min-pause</code>), and the real interval stretches to about 90 s.</p>` },
    { title: 'Checkpoints under backpressure', html: `
<p>When tasks are backpressured, network buffers are full, so barriers wait behind all the queued data. Alignment can take minutes, and checkpoints time out (<code>execution.checkpointing.timeout</code>, default 10 min). The Checkpoints tab shows a long <b>alignment duration</b> and expired checkpoints.</p>
${FA.D('aligned-vs-unaligned')}
<ul>
<li><b>Fix the bottleneck</b> first (Level 12).</li>
<li><b>Unaligned checkpoints</b> (<code>execution.checkpointing.unaligned: true</code>): barriers overtake in-flight data, which is stored as part of the checkpoint. Checkpoint time becomes independent of backpressure, but size and I/O grow.</li>
<li><b>Buffer debloating</b> (<code>taskmanager.network.memory.buffer-debloat.enabled</code>): keeps in-flight data small so aligned barriers move faster.</li>
</ul>` },
    { title: 'Exactly-once: what it really means', html: `
<ul>
<li><b>Exactly-once state</b>: after recovery, every record's effect on Flink state is counted once. Records after the last checkpoint are <i>replayed</i> from the source.</li>
<li><b>End-to-end exactly-once</b> also needs <b>replayable sources</b> (Kafka) and <b>transactional or idempotent sinks</b> (KafkaSink with EXACTLY_ONCE + a transactional id prefix; upserts by key into a DB). Otherwise replays cause duplicates in the external system: <b>at-least-once output</b>.</li>
<li>Transactional Kafka output becomes visible only when the checkpoint completes, so consumers with <code>isolation.level=read_committed</code> see results with checkpoint-interval latency.</li>
</ul>
${FA.D('recovery-replay')}` },
    { title: 'Savepoints', html: `
<table class="t"><tr><th></th><th>Checkpoint</th><th>Savepoint</th></tr>
<tr><td>Purpose</td><td>Automatic failure recovery</td><td>Planned operations: upgrade code, change parallelism, migrate cluster/version, A/B</td></tr>
<tr><td>Owner</td><td>Flink (deleted when superseded, unless retained)</td><td>You (never deleted automatically)</td></tr>
<tr><td>Format</td><td>Backend-specific, may be incremental</td><td>Canonical (portable), or native format if requested</td></tr></table>
<pre><code># stop gracefully with a savepoint (preferred over cancel)
flink stop --savepointPath s3://bucket/savepoints &lt;jobId&gt;
# restart new code / new parallelism from it
flink run -s s3://bucket/savepoints/savepoint-abc123 -p 8 my-job.jar
# if you removed an operator that had state:
flink run -s ... --allowNonRestoredState my-job.jar</code></pre>
${FA.D('savepoint-upgrade')}
${FA.C('warn', 'Assign .uid() to stateful operators', 'State in a savepoint is matched to operators by <b>operator ID</b>. Without explicit <code>.uid()</code>, IDs are generated from the graph structure, so inserting a map can change them and the restore fails or silently drops state. In Beam, state is mapped via transform names, so keep step names stable across upgrades.')}` },
    { title: 'Restart strategies', html: `
<ul>
<li><code>exponential-delay</code>: the default when checkpointing is enabled (Flink 1.19+). Delays grow between attempts, up to a max.</li>
<li><code>fixed-delay</code>: <b><i>N</i></b> attempts with a fixed delay, then FAILED.</li>
<li><code>failure-rate</code>: fail if more than <b><i>N</i></b> failures happen within an interval.</li>
<li><code>none</code>: fail immediately.</li>
</ul>
<p><code>jobmanager.execution.failover-strategy: region</code> restarts only the affected pipelined region. In typical streaming jobs with keyBy (all-to-all), that region is the whole job.</p>
<p>Beam: <code>--checkpointingInterval</code> defaults to <b>-1 = disabled</b>. A Beam streaming job without it has <b>no checkpoints</b>! Also check <code>--numberOfExecutionRetries</code>.</p>` }
  ],
  refs: [['Stateful stream processing: checkpointing & barriers', 'https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/concepts/stateful-stream-processing/'], ['Checkpoints', 'https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/state/checkpoints/'], ['Savepoints', 'https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/state/savepoints/'], ['Checkpointing under backpressure', 'https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/state/checkpointing_under_backpressure/'], ['Task failure recovery', 'https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/state/task_failure_recovery/'], ['Lightweight Asynchronous Snapshots paper', 'https://arxiv.org/abs/1506.08603']],
  quiz: [
    { q: 'In aligned checkpointing, what does a two-input operator do when the barrier arrives on input 1 only?', options: ['Takes its snapshot immediately and forwards the barrier downstream right away', 'Holds back input 1 and keeps processing input 2 until its barrier arrives', 'Drops the records arriving on input 2 until the second barrier shows up', 'Fails the checkpoint, since barriers must arrive on all inputs together'], answer: 1, explain: 'Records on input 1 after the barrier are buffered until the barrier arrives on input 2. That waiting is alignment.' },
    { q: 'Why do aligned checkpoints get slow under backpressure?', options: ['RocksDB compaction blocks the snapshot until it has finished', 'Barriers queue behind full network buffers of in-flight data', 'The JobManager is too busy to collect acknowledgements from tasks', 'Watermarks are late, and barriers must wait for watermarks'], answer: 1, explain: 'Barriers do not overtake data in aligned mode.' },
    { q: 'What do unaligned checkpoints trade?', options: ['Correctness for speed: restored results may contain duplicates', 'Faster checkpoints under backpressure, but larger checkpoints', 'Lower end-to-end latency, in exchange for not snapshotting state', 'Exactly-once for at-least-once, since records may be replayed twice'], answer: 1, explain: 'Still exactly-once, but the in-flight data is persisted too, so there is more data to store.' },
    { q: 'For end-to-end exactly-once into Kafka you need… (select all)', type: 'multi', options: ['Checkpointing enabled', 'A replayable source', 'A transactional (or idempotent) sink', 'Parallelism 1 on the sink'], answer: [0, 1, 2], explain: 'Parallelism is irrelevant.' },
    { q: 'Main purpose of a savepoint?', options: ['Automatic recovery after a TaskManager crashes', 'Planned upgrades, rescaling and migrations, as a user-owned portable snapshot', 'Speeding up checkpoints by storing only the changes', 'Storing logs and metrics of a job for later analysis'], answer: 1, explain: 'Checkpoints are for recovery; savepoints are user-owned, portable snapshots for operations.' },
    { q: 'You added a new map before a stateful window, and restore from a savepoint now fails to map state. Missing practice?', options: ['Using RocksDB instead of the HashMap state backend', 'Setting explicit .uid() on stateful operators', 'Setting allowedLateness on the stateful window', 'Adding rebalance() between the new map and the window'], answer: 1, explain: 'Stable uids keep the operator → state mapping across graph changes.' },
    { q: 'You removed a stateful operator. Which flag allows restoring the rest?', options: ['--skipMissingOperatorState', '--allowNonRestoredState', '--ignoreState', '-p 0'], answer: 1, explain: 'It skips state that has no matching operator.' },
    { q: 'Default of Beam\'s <code>--checkpointingInterval</code> on the FlinkRunner?', options: ['60000 ms (one minute)', '-1, meaning checkpointing is disabled', '10 s, tuned for low latency', '5 min (300000 ms)'], answer: 1, explain: 'You must set it explicitly for streaming jobs.' },
    { q: 'Best way to stop a job for an upgrade?', options: ['Kill the TaskManagers and restore from the last checkpoint', 'flink stop --savepointPath … (stop with savepoint, then restore from it)', 'flink cancel without a savepoint, then resubmit', 'Delete the checkpoint directory, then cancel the job'], answer: 1, explain: 'Stop-with-savepoint produces a consistent snapshot and finishes cleanly.' },
    { q: 'Checkpoints are triggered every 60 s. Which records does the state in checkpoint 7 reflect?', options: ['Records with event times in the 60 s before checkpoint 7 was triggered', 'Every record that came before barrier 7 in its stream, whatever its event time', 'Only the records read since checkpoint 6, because each checkpoint stores just the changes', 'Records whose windows the watermark had closed when barrier 7 passed'], answer: 1, explain: 'Barrier 7 marks a position (offset) in each stream, not a time range. The checkpoint holds the full state as of that position, not a delta.' },
    { q: 'Default checkpoint timeout?', options: ['1 min', '10 min', '1 hour', 'no timeout'], answer: 1, explain: 'execution.checkpointing.timeout defaults to 10 minutes.' }
  ]
});
