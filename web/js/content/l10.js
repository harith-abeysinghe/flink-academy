FA.registerLevel({
  id: 10, track: 'Time & reliability', icon: '📸', minutes: 45,
  title: 'Checkpoints, savepoints & recovery',
  summary: 'Barriers, alignment, unaligned checkpoints, exactly-once vs end-to-end, savepoints, uids, restart strategies.',
  objectives: ['Explain how barriers create consistent snapshots', 'Explain why operators align barriers, and what unaligned checkpoints store instead', 'Know why backpressure slows aligned checkpoints', 'Use savepoints for upgrades and rescaling', 'Configure restart and checkpoint settings sensibly'],
  sections: [
    { title: 'How a checkpoint works', html: `
<ol>
<li>The JobMaster's checkpoint coordinator triggers checkpoint <b><i>n</i></b>; sources record their position (e.g. Kafka offsets) and inject <b>barrier <i>n</i></b> into their output streams.</li>
<li>Barriers flow <b>with the data</b>, never overtaking records (in aligned mode). The state in checkpoint <b><i>n</i></b> reflects exactly the records that came before barrier <b><i>n</i></b>.</li>
<li>An operator with several inputs <b>aligns</b>: it waits until barrier <b><i>n</i></b> has arrived on <b>all</b> inputs, then snapshots its state and forwards the barrier.</li>
<li>Every task <b>acknowledges</b> to the coordinator once its snapshot is stored. When <b>all</b> tasks have acknowledged, checkpoint <b><i>n</i></b> is <b>complete</b>; the coordinator tells the tasks, and transactional sinks commit (two-phase commit, e.g. KafkaSink EXACTLY_ONCE).</li>
</ol>
${FA.D('checkpoint-flow')}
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
    { title: 'Why barriers have to be aligned', html: `
<p>Alignment is only needed when an operator reads from <b>more than one input channel</b>. That is far more common than "an operator with two inputs" sounds:</p>
<ul>
<li>After a <code>keyBy</code>, <code>rebalance</code> or <code>broadcast</code>, every downstream subtask has <b>one channel per upstream subtask</b>. A window at parallelism 4 behind a map at parallelism 4 has 4 input channels per subtask, and aligns on all 4.</li>
<li>Joins, <code>connect</code> and <code>union</code> add channels from each input stream.</li>
<li>Only sources and operators fed by a single FORWARD channel (one-to-one, usually chained) never align.</li>
</ul>
<p>Barrier <b><i>n</i></b> travels through each channel at its own speed, so it reaches the operator on one channel first. The operator now has records on the other channels that are still <i>before</i> barrier <b><i>n</i></b>, and records on the first channel that are already <i>after</i> it. The snapshot must contain the first kind and not the second. There are four ways to react, and only two are correct:</p>
${FA.D('why-alignment')}
<table class="t"><tr><th></th><th>Snapshot taken at</th><th>Blocks inputs?</th><th>Also saved</th><th>Result after a restore</th></tr>
<tr><td>Snapshot at the first barrier, nothing saved</td><td>first barrier</td><td>no</td><td>nothing</td><td>records before the barrier on slower channels are <b>lost</b> (no Flink mode does this)</td></tr>
<tr><td><code>AT_LEAST_ONCE</code> mode</td><td>last barrier</td><td>no</td><td>nothing</td><td>records after the barrier on faster channels are <b>counted twice</b></td></tr>
<tr><td><b>Aligned</b> (<code>EXACTLY_ONCE</code>, default)</td><td>last barrier</td><td><b>yes</b>, each channel once its barrier arrived</td><td>nothing</td><td>exactly once</td></tr>
<tr><td><b>Unaligned</b> (<code>EXACTLY_ONCE</code>)</td><td>first barrier</td><td>no</td><td>the <b>in-flight records</b> the barrier overtook</td><td>exactly once</td></tr></table>
<p>The mode is set with <code>execution.checkpointing.mode</code> (<code>EXACTLY_ONCE</code> by default, or <code>AT_LEAST_ONCE</code>). Unaligned is a variant of exactly-once that you switch on separately.</p>` },
    { title: 'Aligned checkpoints in detail', html: `
<p>In aligned mode a barrier never overtakes a record. Inside one subtask with several input channels, this happens:</p>
<ol>
<li>Barrier <b><i>n</i></b> arrives on channel 1. The subtask <b>stops reading</b> channel 1. Records behind the barrier stay in the network buffers.</li>
<li>It keeps processing the other channels normally, until barrier <b><i>n</i></b> arrives on each of them. Each one is blocked as soon as its barrier arrives.</li>
<li>When the last barrier arrives, the state holds exactly the records before barrier <b><i>n</i></b>. The subtask forwards barrier <b><i>n</i></b> on <b>all</b> its outputs, takes its snapshot (the upload runs asynchronously) and unblocks every channel.</li>
</ol>
${FA.W('barriers', {})}
<p>Blocking has a side effect: a blocked channel stops returning credits, so its upstream subtask fills its output buffers and is <b>backpressured</b> for the duration of the alignment. The time from the first to the last barrier is the <b>alignment duration</b>.</p>
<p>Under backpressure it gets worse. All network buffers are full, and a barrier can only move as fast as the slow operator drains the records queued in front of it. Barriers need minutes to arrive (a long <b>start delay</b>), alignment stretches, and checkpoints expire after <code>execution.checkpointing.timeout</code> (default 10 min).</p>
${FA.D('aligned-vs-unaligned')}` },
    { title: 'Unaligned checkpoints in detail', html: `
<p>Unaligned checkpoints (<code>execution.checkpointing.unaligned: true</code>; newer versions also accept <code>execution.checkpointing.unaligned.enabled</code>) remove the waiting:</p>
<ol>
<li>As soon as barrier <b><i>n</i></b> <b>arrives in the input buffers</b> of any channel, it jumps the queue. The subtask does not wait until it has processed the records in front of it.</li>
<li>The subtask snapshots its state right away and puts barrier <b><i>n</i></b> at the <b>front</b> of its output buffers, so it overtakes everything queued there too. Downstream sees the barrier almost immediately.</li>
<li>Every record the barrier jumped over becomes part of the checkpoint as <b>in-flight data</b>: the records ahead of it in the input buffers, the records it overtook in the output buffers, and records on the other channels that arrive before their own barrier <b><i>n</i></b>.</li>
<li>Nothing is blocked. Processing goes on while the state and the in-flight data are uploaded.</li>
</ol>
<p>On a restore, Flink loads the state, puts the in-flight records back into the buffers and processes them <b>before</b> any new data from the sources. Each record still counts exactly once.</p>
<table class="t"><tr><th></th><th>Aligned</th><th>Unaligned</th></tr>
<tr><td>Checkpoint time under backpressure</td><td>grows with the backpressure (barrier waits behind full buffers)</td><td>roughly independent of backpressure</td></tr>
<tr><td>Checkpoint size</td><td>state only</td><td>state + in-flight data (up to the content of all network buffers)</td></tr>
<tr><td>Blocks inputs</td><td>yes, during alignment</td><td>no</td></tr>
<tr><td>Storage I/O, restore time</td><td>lower</td><td>higher: more to write, and in-flight data to reprocess</td></tr>
<tr><td>Savepoints</td><td colspan="2">always aligned, whichever mode the checkpoints use</td></tr></table>
<p>Unaligned checkpoints need <code>EXACTLY_ONCE</code> mode and <code>max-concurrent-checkpoints: 1</code>.</p>
${FA.C('tip', 'The best of both: aligned with a timeout', 'With unaligned checkpoints enabled, set <code>execution.checkpointing.aligned-checkpoint-timeout</code> (e.g. 30 s; older versions call it <code>alignment-timeout</code>). A checkpoint starts <b>aligned</b>, and only switches to unaligned on a subtask whose alignment takes longer than the timeout. With no backpressure you get small aligned checkpoints; under backpressure you still get checkpoints through. With the default of 0, every checkpoint starts unaligned.')}` },
    { title: 'Reading the Checkpoints tab', html: `
<p>Open a checkpoint in the <b>Checkpoints</b> tab and expand an operator: each subtask shows where the time went.</p>
<table class="t"><tr><th>Metric</th><th>What it measures</th><th>If it is large</th></tr>
<tr><td><b>Start Delay</b></td><td>Trigger until the first barrier reaches the subtask</td><td>Barriers queue behind full buffers: backpressure upstream</td></tr>
<tr><td><b>Alignment Duration</b></td><td>First barrier until the last barrier (aligned only)</td><td>Channels deliver barriers at very different times: backpressure or skew</td></tr>
<tr><td><b>Sync Duration</b></td><td>The short pause to take the point-in-time view of state</td><td>Usually milliseconds. Large values point at the subtask itself, e.g. a slow local disk for the RocksDB flush</td></tr>
<tr><td><b>Async Duration</b></td><td>Uploading the snapshot to checkpoint storage</td><td>Large state or slow storage: consider incremental RocksDB checkpoints</td></tr>
<tr><td><b>Processed / Persisted in-flight data</b></td><td>Bytes processed during alignment / bytes saved as in-flight data (unaligned)</td><td>Big buffers under backpressure: buffer debloating helps</td></tr></table>
<p>What to do about slow checkpoints, in order:</p>
<ul>
<li><b>Fix the bottleneck</b> first (Level 12). Backpressure is the cause; long alignment is only the symptom.</li>
<li><b>Buffer debloating</b> (<code>taskmanager.network.memory.buffer-debloat.enabled: true</code>): keeps only about 1 s of data in the network buffers, so aligned barriers have less to wait behind, and unaligned checkpoints have less in-flight data to store.</li>
<li><b>Unaligned checkpoints</b>, ideally with an aligned-checkpoint timeout, when backpressure is expected (spikes, catch-up after downtime) and checkpoints must still complete.</li>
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
    { q: 'A window subtask behind a <code>keyBy</code> reads from a map running at parallelism 6. On how many input channels does it align a barrier?', type: 'number', answer: 6, explain: 'After a keyBy every downstream subtask has one channel per upstream subtask, and it waits for the barrier on each of them.' },
    { q: 'In <code>AT_LEAST_ONCE</code> mode, barrier 7 has arrived on input A but not yet on input B. What happens to the next record on A?', options: ['It waits in the network buffer until barrier 7 also arrives on input B', 'It is processed now, so after a restore it may be counted twice', 'It is dropped, because it already belongs to checkpoint 8', 'It is saved into checkpoint 7 as in-flight data'], answer: 1, explain: 'AT_LEAST_ONCE never blocks. The record after the barrier lands in the state of checkpoint 7, and after a restore the source re-reads it.' },
    { q: 'With unaligned checkpoints, what does checkpoint 7 store besides operator state?', options: ['A copy of each Kafka partition up to the offsets saved for barrier 7', 'The in-flight records that barrier 7 overtook in the network buffers', 'Every record processed since checkpoint 6 completed, as a change log', 'Nothing else; it only skips the alignment, the content is identical'], answer: 1, explain: 'The barrier jumps over buffered records. Those records are saved with the checkpoint and processed first after a restore.' },
    { q: 'Which setting starts each checkpoint aligned and switches to unaligned only where alignment takes too long?', options: ['execution.checkpointing.tolerable-failed-checkpoints', 'execution.checkpointing.aligned-checkpoint-timeout', 'taskmanager.network.memory.buffer-debloat.enabled', 'execution.checkpointing.min-pause'], answer: 1, explain: 'It needs unaligned checkpoints enabled. With the default of 0, checkpoints start unaligned straight away.' },
    { q: 'Default checkpoint timeout?', options: ['1 min', '10 min', '1 hour', 'no timeout'], answer: 1, explain: 'execution.checkpointing.timeout defaults to 10 minutes.' }
  ]
});
