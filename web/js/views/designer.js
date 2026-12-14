/* Pipeline Designer: build a pipeline from everyday operations, see how Flink chains them into tasks,
   and get plain-language advice on what to improve. */
(function (FA) {
  'use strict';
  const h = FA.h;
  const NS = 'http://www.w3.org/2000/svg';
  const S = (tag, attrs, text) => { const e = document.createElementNS(NS, tag); for (const k in attrs) e.setAttribute(k, attrs[k]); if (text !== undefined) e.textContent = text; return e; };
  let uid = 1;

  /* ---------- the operations a user can pick ---------- */
  const OPS = {
    source: { icon: '📥', label: 'Read from Kafka', api: 'env.fromSource(KafkaSource)', source: true, defaults: { topic: 'orders' },
      what: 'A KafkaSource reads the topic. Each source subtask owns one or more partitions. Messages keep their order within a partition.',
      fields: [['topic', 'Topic', 'text']] },
    parse: { icon: '🧾', label: 'Parse Kafka messages', api: 'map() / process()', defaults: { onError: 'fail' },
      what: 'Turns the raw JSON bytes into typed objects such as Order. It keeps no state, so it can chain with the source.',
      fields: [['onError', 'If a message cannot be parsed', 'select', [['fail', 'Throw: fail the job'], ['skip', 'Skip it and log'], ['dlq', 'Send to a dead-letter topic']]]] },
    validate: { icon: '✅', label: 'Validate messages', api: 'filter() / process()', defaults: { invalid: 'drop' },
      what: 'Checks required fields and value ranges. It is a stateless filter, so it chains with its neighbours. Do it early, so bad data never pays for a shuffle.',
      fields: [['invalid', 'Invalid messages', 'select', [['drop', 'Drop them'], ['dlq', 'Send to a dead-letter topic']]]] },
    watermark: { icon: '⏱️', label: 'Assign event time', api: 'assignTimestampsAndWatermarks()', defaults: { delay: '5s' },
      what: 'Reads the event time from each message and sends watermarks, which mean "no older events are expected". Event-time windows and timers need them.',
      fields: [['delay', 'Allowed out-of-orderness', 'select', [['1s', '1 second'], ['5s', '5 seconds'], ['30s', '30 seconds'], ['2m', '2 minutes']]]] },
    keyby: { icon: '🔑', label: 'Order by key', api: 'keyBy(...)', defaults: { key: 'orderId' },
      what: 'keyBy is not an operator, so it never shows as its own box in the Flink UI. It turns the next edge into HASH: every message with the same key goes to the same subtask, in arrival order. Flink does not sort anything. Order is kept per key, not by timestamp.',
      fields: [['key', 'Key field', 'text']] },
    window: { icon: '🪟', label: 'Windowing', api: 'window().aggregate()', state: true, defaults: { type: 'tumbling', time: 'event', fn: 'full' },
      what: 'Groups the messages for each key into time buckets and sends one result when a window closes. It keeps state.',
      fields: [['type', 'Window type', 'select', [['tumbling', 'Tumbling (fixed, 1 min)'], ['sliding', 'Sliding (5 min every 1 min)'], ['session', 'Session (10 min gap)']]],
        ['time', 'Time', 'select', [['event', 'Event time (from the message)'], ['processing', 'Processing time (wall clock)']]],
        ['fn', 'How the result is computed', 'select', [['full', 'Collect everything, then compute'], ['incr', 'Aggregate as messages arrive']]]] },
    latest: { icon: '🆕', label: 'Select latest message', api: 'KeyedProcessFunction + ValueState', state: true, defaults: { ttl: false },
      what: 'Keeps the newest message for each key in ValueState and sends it on when it changes. This is deduplication, or an "upsert" stream. It keeps state.',
      fields: [['ttl', 'Forget keys idle for 24h (state TTL)', 'check']] },
    enrich: { icon: '🔗', label: 'Enrich with a lookup', api: 'map() / AsyncDataStream', defaults: { mode: 'sync' },
      what: 'Adds data from an outside service or database, such as customer details for each order.',
      fields: [['mode', 'How the lookup is called', 'select', [['sync', 'One blocking call per message'], ['async-unordered', 'Async I/O, results in any order'], ['async-ordered', 'Async I/O, input order kept']]]] },
    kafka: { icon: '📤', label: 'Publish to Kafka topic', api: 'sinkTo(KafkaSink)', sink: true, defaults: { topic: 'orders-out', guarantee: 'alo' },
      what: 'KafkaSink writes the results to a topic. EXACTLY_ONCE uses Kafka transactions, which are committed when a checkpoint completes.',
      fields: [['topic', 'Topic', 'text'], ['guarantee', 'Delivery guarantee', 'select', [['alo', 'At-least-once'], ['eo', 'Exactly-once']]]] },
    db: { icon: '🗄️', label: 'Persist to DB', api: 'JdbcSink', sink: true, defaults: { write: 'single' },
      what: 'Writes rows to a database over JDBC.',
      fields: [['write', 'How rows are written', 'select', [['single', 'One INSERT per message'], ['batch', 'Batched INSERTs'], ['upsert', 'Batched UPSERTs (idempotent)']]]] }
  };
  const ORDER = ['source', 'parse', 'validate', 'watermark', 'keyby', 'window', 'latest', 'enrich', 'kafka', 'db'];
  const HEAVY = ['keyby', 'window', 'latest', 'enrich'];
  const TASK_COLORS = ['#1677ff', '#13a8a8', '#722ed1', '#fa8c16', '#eb2f96', '#389e0d', '#2f54eb', '#d4380d'];

  const mk = (kind, cfg, p) => ({ uid: uid++, kind, p: p || 0, cfg: Object.assign({}, OPS[kind].defaults, cfg || {}) });
  const PRESETS = {
    naive: { label: 'A first attempt (has problems)', make: () => ({ parallelism: 4, partitions: 4, checkpointing: false, steps: [
      mk('source', {}, 8), mk('keyby'), mk('parse'), mk('enrich'), mk('validate'), mk('window'), mk('db'), mk('kafka')] }) },
    latest: { label: 'Latest order status (well designed)', make: () => ({ parallelism: 4, partitions: 4, checkpointing: true, steps: [
      mk('source'), mk('parse', { onError: 'dlq' }), mk('validate', { invalid: 'dlq' }), mk('keyby'), mk('latest', { ttl: true }),
      mk('enrich', { mode: 'async-ordered' }), mk('db', { write: 'upsert' }), mk('kafka', { guarantee: 'eo' })] }) },
    blank: { label: 'Start from scratch', make: () => ({ parallelism: 4, partitions: 4, checkpointing: true, steps: [mk('source')] }) }
  };

  /* ---------- small job helpers (fixes use them; they work by uid so indexes may shift) ---------- */
  const idxOf = (job, id) => job.steps.findIndex(s => s.uid === id);
  const firstIdx = (job, kind, from) => job.steps.findIndex((s, i) => i >= (from || 0) && s.kind === kind);
  const lbl = s => OPS[s.kind].label;
  function removeStep(job, id) { const i = idxOf(job, id); if (i >= 0) job.steps.splice(i, 1); }
  function insertAt(job, i, step) { job.steps.splice(Math.max(0, Math.min(i, job.steps.length)), 0, step); return step; }
  function moveAfter(job, id, anchorId) {
    const i = idxOf(job, id); if (i < 0) return;
    const [s] = job.steps.splice(i, 1);
    const a = anchorId == null ? -1 : idxOf(job, anchorId);
    job.steps.splice(a + 1, 0, s);
  }
  function moveBefore(job, id, anchorId) {
    const i = idxOf(job, id); if (i < 0) return;
    const [s] = job.steps.splice(i, 1);
    job.steps.splice(idxOf(job, anchorId), 0, s);
  }
  /* The last preparation step (source, parse, validate, event time) that comes before any heavy step:
     new preparation steps go right after it. */
  function prepAnchor(job, except) {
    let heavy = job.steps.findIndex(s => HEAVY.includes(s.kind));
    if (heavy < 0) heavy = job.steps.length;
    let anchor = null;
    job.steps.forEach((s, i) => { if (i < heavy && s.uid !== except && ['source', 'parse', 'validate', 'watermark'].includes(s.kind)) anchor = s.uid; });
    return anchor;
  }
  const effP = (job, s) => s.p || job.parallelism;

  /* ---------- turn the step list into Flink operators, edges and tasks ---------- */
  function physical(job) {
    const nodes = [], tasks = [];
    let last = null, hashBy = null;
    job.steps.forEach((s, i) => {
      const K = OPS[s.kind];
      if (s.kind === 'keyby') { hashBy = s; return; }
      const keyed = K.source ? null : hashBy;
      const windowAll = s.kind === 'window' && !keyed;
      const p = windowAll ? 1 : effP(job, s);
      const input = K.source ? null : last;
      let strat = null;
      if (input) strat = (keyed || windowAll) ? 'HASH' : (p !== input.p ? 'REBALANCE' : 'FORWARD');
      const node = { step: s, i, p, input, strat, keyedBy: keyed, windowAll, sink: !!K.sink };
      if (strat === 'FORWARD') node.task = input.task;
      else { node.task = { id: tasks.length + 1, nodes: [], input: input ? input.task : null, strat, by: keyed, p }; tasks.push(node.task); }
      node.task.nodes.push(node);
      nodes.push(node);
      if (K.source) hashBy = null;
      if (!K.sink) { last = node; hashBy = null; }
    });
    return { nodes, tasks, danglingKey: hashBy };
  }

  /* ---------- the advice engine ---------- */
  const SEV = { bad: 0, warn: 1, tip: 2, good: 3 };
  const PENALTY = { bad: 25, warn: 10, tip: 3, good: 0 };

  function analyze(job) {
    const steps = job.steps, phys = physical(job);
    const issues = [];
    const add = (sev, title, body, at, fix) => issues.push({ sev, title, body, at: at || [], fix: fix || null });
    const byUid = new Map(phys.nodes.map(n => [n.step.uid, n]));
    const before = (i, kinds) => steps.slice(0, i).filter(s => kinds.includes(s.kind));
    const nextSpine = i => steps.slice(i + 1).find(s => !OPS[s.kind].sink);
    const hasKind = k => steps.some(s => s.kind === k);
    const orderedByKey = i => before(i, ['keyby']).length > 0;

    /* 1. Source and sinks */
    const sources = steps.filter(s => s.kind === 'source');
    if (!sources.length) add('bad', 'There is no source', 'A pipeline starts by reading from somewhere. Without "Read from Kafka" no data ever comes in.', [],
      { label: 'Add "Read from Kafka" at the start', run: j => insertAt(j, 0, mk('source')) });
    else if (steps[0].kind !== 'source') add('bad', 'The source must come first', `"${lbl(steps[0])}" is placed before the Kafka source, so it has no input.`, [sources[0].uid],
      { label: 'Move the source to the top', run: j => moveAfter(j, sources[0].uid, null) });
    sources.slice(1).forEach(s => add('warn', 'A second source starts a separate stream', 'This designer draws a single stream. A second Kafka source would start a new, unconnected stream, and the steps after it lose their input from the first one. To read two topics, give one source both topics.', [s.uid],
      { label: 'Remove the extra source', run: j => removeStep(j, s.uid) }));
    if (!steps.some(s => OPS[s.kind].sink)) add('bad', 'Nothing leaves the pipeline', 'There is no sink, so the results go nowhere. Flink refuses to start a job that has no sink.', [],
      { label: 'Add "Publish to Kafka topic"', run: j => insertAt(j, j.steps.length, mk('kafka')) });

    ['parse', 'validate', 'watermark', 'latest'].forEach(kind => {
      steps.filter(s => s.kind === kind).slice(1).forEach(s => add('warn', `"${OPS[kind].label}" appears twice`, `The second "${OPS[kind].label}" repeats work the first one already did. It adds an extra operator${OPS[kind].state ? ', extra state and an extra keyBy shuffle' : ''} and changes nothing in the result.`, [s.uid],
        { label: 'Remove the repeated step', run: j => removeStep(j, s.uid) }));
    });

    /* 2. Parsing */
    const parse = steps.find(s => s.kind === 'parse');
    const needsFields = steps.filter(s => ['validate', 'watermark', 'keyby', 'window', 'latest', 'enrich'].includes(s.kind));
    if (!parse && needsFields.length) {
      add('bad', 'Messages are never parsed', `${needsFields.map(s => `"${lbl(s)}"`).join(', ')} need fields such as the key or the timestamp, but the messages are still raw bytes.`, needsFields.map(s => s.uid),
        { label: 'Add "Parse Kafka messages" after the source', run: j => { const a = firstIdx(j, 'source'); insertAt(j, a + 1, mk('parse')); } });
    }
    if (parse) {
      const pi = idxOf(job, parse.uid), si = firstIdx(job, 'source');
      const early = steps.slice(si + 1, pi).filter(s => !OPS[s.kind].sink && s.kind !== 'source');
      if (si >= 0 && early.length) add('warn', 'Steps run before the message is parsed', `${early.map(s => `"${lbl(s)}"`).join(', ')} come${early.length > 1 ? '' : 's'} before parsing, so ${early.length > 1 ? 'they work' : 'it works'} on raw bytes and cannot read the key or any field. Parse right after reading.`, early.map(s => s.uid).concat(parse.uid),
        { label: 'Move parsing right after the source', run: j => moveAfter(j, parse.uid, j.steps[firstIdx(j, 'source')].uid) });
      if (parse.cfg.onError === 'fail') add('warn', 'One broken message can stop the whole job', 'If parsing throws, the job fails and restarts from the last checkpoint. Then it reads the same broken message again and fails again: a "poison pill" restart loop. Send bad messages to a dead-letter topic instead.', [parse.uid],
        { label: 'Send bad messages to a dead-letter topic', run: j => { j.steps[idxOf(j, parse.uid)].cfg.onError = 'dlq'; } });
    }

    /* 3. Validation */
    const validate = steps.find(s => s.kind === 'validate');
    if (!validate && parse) add('tip', 'No validation step', 'Messages with missing keys or impossible values flow straight into state and into your sinks. A cheap filter right after parsing protects everything downstream.', [],
      { label: 'Add "Validate messages" after parsing', run: j => insertAt(j, idxOf(j, parse.uid) + 1, mk('validate')) });
    if (validate) {
      const vi = idxOf(job, validate.uid);
      const costly = before(vi, HEAVY);
      if (costly.length) {
        const why = [];
        if (costly.some(s => s.kind === 'keyby')) why.push('cross the network in a shuffle');
        if (costly.some(s => s.kind === 'enrich')) why.push('trigger lookups');
        if (costly.some(s => s.kind === 'window' || s.kind === 'latest')) why.push('end up in state');
        add('warn', 'Validate before the expensive steps', `Validation comes after ${costly.map(s => `"${lbl(s)}"`).join(', ')}. Invalid messages ${why.join(', ')} before they are thrown away. Move validation up so they are dropped while it is still cheap.`, [validate.uid].concat(costly.map(s => s.uid)),
          { label: 'Move validation right after parsing', run: j => { const a = firstIdx(j, 'parse') >= 0 ? j.steps[firstIdx(j, 'parse')].uid : (firstIdx(j, 'source') >= 0 ? j.steps[firstIdx(j, 'source')].uid : null); moveAfter(j, validate.uid, a); } });
      }
    }

    /* 4. keyBy */
    steps.forEach((s, i) => {
      if (s.kind !== 'keyby') return;
      const nxt = nextSpine(i);
      if (nxt && (nxt.kind === 'window' || nxt.kind === 'latest')) return;
      const target = steps.slice(i + 1).find(t => (t.kind === 'window' || t.kind === 'latest') && !(byUid.get(t.uid) || {}).keyedBy);
      const body = !nxt
        ? `keyBy only says where each message goes. Nothing after it uses the key, so you pay for a network shuffle for nothing. Within a Kafka partition, messages are already in order. KafkaSink picks the output partition from the record key, so you do not need keyBy for that.`
        : `keyBy only affects the step right after it. Here that step is "${lbl(nxt)}", which keeps no per-key state, so every message is serialized and sent over the network for nothing. After "${lbl(nxt)}" the stream is not keyed any more.`;
      add('warn', 'A shuffle that nobody uses', body, [s.uid].concat(nxt ? [nxt.uid] : []),
        target ? { label: `Move it right before "${lbl(target)}"`, run: j => moveBefore(j, s.uid, target.uid) }
          : { label: 'Remove this keyBy', run: j => removeStep(j, s.uid) });
    });

    /* 5. Stateful steps need a key */
    phys.nodes.forEach(n => {
      const s = n.step;
      if (s.kind !== 'window' && s.kind !== 'latest') return;
      if (n.keyedBy) return;
      const keyName = (steps.find(x => x.kind === 'keyby') || { cfg: { key: 'orderId' } }).cfg.key;
      if (s.kind === 'window') add('bad', 'A window without keyBy runs on a single subtask', 'Without a key, Flink runs it as windowAll() with parallelism 1. Every message in the job goes through one thread, and adding machines does not help. Key the stream first, so each subtask handles its own share of the keys.', [s.uid],
        { label: `Add "Order by key" (${keyName}) before it`, run: j => insertAt(j, idxOf(j, s.uid), mk('keyby', { key: keyName })) });
      else add('bad', '"Select latest" needs a key', 'Latest per what? The newest message is kept in per-key state (ValueState), which only exists on a keyed stream. Flink rejects this step without a keyBy right before it.', [s.uid],
        { label: `Add "Order by key" (${keyName}) before it`, run: j => insertAt(j, idxOf(j, s.uid), mk('keyby', { key: keyName })) });
    });

    /* 6. Event time and windows */
    steps.forEach((s, i) => {
      if (s.kind !== 'window') return;
      if (s.cfg.time === 'event' && !before(i, ['watermark']).length) add('bad', 'This event-time window never closes', 'Event-time windows close when a watermark passes the end of the window. Nothing in this pipeline creates watermarks, so the windows stay open forever and no result ever comes out.', [s.uid],
        { label: 'Add "Assign event time" early in the pipeline', run: j => { const a = prepAnchor(j); insertAt(j, a == null ? 0 : idxOf(j, a) + 1, mk('watermark')); } });
      if (s.cfg.time === 'processing') add('tip', 'Processing-time windows are not repeatable', 'With processing time, a message lands in a window based on when Flink sees it, not when it happened. If you replay the same data after an outage, you get different results. Event time is repeatable.', [s.uid],
        { label: 'Use event time', run: j => { j.steps[idxOf(j, s.uid)].cfg.time = 'event'; } });
      if (s.cfg.fn === 'full') add('warn', 'The window keeps every message until it closes', 'With "collect everything, then compute" (ProcessWindowFunction), every message of every open window stays in state until the window fires. Then all of them are processed at once, which means large state and a CPU spike at each window end. For counts, sums, min/max or "latest", aggregate as messages arrive: Flink then keeps only one small accumulator per key and window.', [s.uid],
        { label: 'Aggregate as messages arrive', run: j => { j.steps[idxOf(j, s.uid)].cfg.fn = 'incr'; } });
    });
    const wm = steps.find(s => s.kind === 'watermark');
    if (wm) {
      const wi = idxOf(job, wm.uid);
      const late = before(wi, HEAVY);
      if (late.length) add('warn', 'Assign event time as early as possible', `Event time is assigned after ${late.map(s => `"${lbl(s)}"`).join(', ')}. The steps before it cannot use event time. Watermarks made after a shuffle also mix messages from many partitions, so they move forward unevenly. Do it right after parsing and validation.`, [wm.uid],
          { label: 'Move it right after parsing and validation', run: j => moveAfter(j, wm.uid, prepAnchor(j, wm.uid)) });
      const users = steps.filter(s => s.kind === 'window' && s.cfg.time === 'event');
      if (!users.length) add('tip', 'Watermarks that nothing uses', 'No event-time window comes after this step, so the watermarks do nothing. You can remove it to keep the pipeline simple.', [wm.uid],
        { label: 'Remove "Assign event time"', run: j => removeStep(j, wm.uid) });
    }

    /* 7. Select latest */
    steps.forEach(s => {
      if (s.kind === 'latest' && !s.cfg.ttl) add('warn', 'State that only ever grows', 'One entry is kept for every key ever seen. Order IDs never repeat, so this state grows without limit: checkpoints get slower and the job eventually runs out of memory or disk. Set a TTL so keys that have been idle are forgotten.', [s.uid],
        { label: 'Forget keys idle for 24h (TTL)', run: j => { j.steps[idxOf(j, s.uid)].cfg.ttl = true; } });
    });

    /* 8. Enrichment */
    steps.forEach((s, i) => {
      if (s.kind !== 'enrich') return;
      if (s.cfg.mode === 'sync') add('warn', 'A blocking lookup slows every message', 'Each message waits for a network round trip (1–10 ms), and the subtask does nothing else meanwhile. That caps each subtask at a few hundred messages per second and causes backpressure all the way back to Kafka. Async I/O keeps many lookups in flight at once.', [s.uid],
        { label: 'Use Async I/O', run: j => { j.steps[idxOf(j, s.uid)].cfg.mode = orderedByKey(idxOf(j, s.uid)) ? 'async-ordered' : 'async-unordered'; } });
      if (s.cfg.mode === 'async-unordered' && orderedByKey(i)) add('warn', 'Unordered async lookups undo your ordering', 'You keyed the stream to keep the messages for each key in order. But unorderedWait sends out each result as soon as its lookup returns, so an older update can overtake a newer one. Use orderedWait: it sends results in input order.', [s.uid],
        { label: 'Keep input order (orderedWait)', run: j => { j.steps[idxOf(j, s.uid)].cfg.mode = 'async-ordered'; } });
      const reducer = steps.slice(i + 1).find(t => t.kind === 'latest' || t.kind === 'window');
      if (reducer) add('tip', 'Enrich after you reduce the data', `"${lbl(reducer)}" comes later and throws most messages away. If you enrich only what is left, you make far fewer lookups. This works as long as the lookup key (for example customerId) is still in its output.`, [s.uid, reducer.uid],
        { label: `Move enrichment after "${lbl(reducer)}"`, run: j => moveAfter(j, s.uid, reducer.uid) });
    });

    /* 9. Sinks and delivery guarantees */
    steps.forEach((s, i) => {
      if (s.kind === 'db' && s.cfg.write === 'single') add('warn', 'One database round trip per message', 'Each message is a separate INSERT and commit. The database becomes the slowest part of the pipeline, and its backpressure reaches all the way back to Kafka. Batch the writes: 1,000 rows in one statement cost about as much as one.', [s.uid],
        { label: 'Use batched upserts', run: j => { j.steps[idxOf(j, s.uid)].cfg.write = 'upsert'; } });
      if (s.kind === 'db' && s.cfg.write === 'batch') add('tip', 'Plain INSERTs create duplicate rows after a restart', 'After a failure, Flink replays the messages since the last checkpoint, so some rows are written twice. With an UPSERT (INSERT … ON CONFLICT DO UPDATE), writing the same row twice is harmless, so the result is effectively exactly-once.', [s.uid],
        { label: 'Use batched upserts', run: j => { j.steps[idxOf(j, s.uid)].cfg.write = 'upsert'; } });
      if (s.kind === 'kafka' && s.cfg.guarantee === 'eo' && !job.checkpointing) add('bad', 'Exactly-once Kafka without checkpoints never commits', 'Kafka transactions are committed when a checkpoint completes. With checkpointing off, nothing is ever committed, so consumers that read only committed data (read_committed) never see a single message.', [s.uid],
        { label: 'Turn checkpointing on', run: j => { j.checkpointing = true; } });
      if (s.kind === 'kafka' && s.cfg.guarantee === 'alo') add('tip', 'Consumers may see duplicates', 'At-least-once means that after a restart, the messages since the last checkpoint are written again. That is fine if consumers handle duplicates. If not, switch to exactly-once. It has a cost: results become visible only when a checkpoint completes.', [s.uid],
        { label: 'Use exactly-once', run: j => { j.steps[idxOf(j, s.uid)].cfg.guarantee = 'eo'; } });
      if (OPS[s.kind].sink && validate && i < idxOf(job, validate.uid) && !before(i, ['validate']).length) add('tip', 'Unvalidated data is written out', `"${lbl(s)}" receives messages before they are validated. Keep this only if you really want a raw copy.`, [s.uid],
        { label: 'Move it after validation', run: j => moveAfter(j, s.uid, validate.uid) });
    });
    if (!job.checkpointing) add('warn', 'Checkpointing is off', 'If anything fails, all state (windows, latest values) is lost. Kafka reading starts again from the consumer group offsets, which skips or repeats messages. Turn on checkpointing for any job that keeps state or writes to a sink.', [],
      { label: 'Turn checkpointing on', run: j => { j.checkpointing = true; } });

    /* 10. Parallelism */
    const srcNode = phys.nodes.find(n => n.step.kind === 'source');
    const srcTooWide = srcNode && srcNode.p > job.partitions;
    if (srcTooWide) add('warn', 'More source subtasks than Kafka partitions', `The topic has ${job.partitions} partitions but the source runs ${srcNode.p} subtasks, so ${srcNode.p - job.partitions} of them get no partition and sit idle. Idle source subtasks also hold back watermarks unless you set withIdleness(). Match the source parallelism to the partition count.`, [srcNode.step.uid],
      { label: `Set the source parallelism to ${job.partitions}`, run: j => { const s = j.steps[idxOf(j, srcNode.step.uid)]; s.p = job.partitions === j.parallelism ? 0 : job.partitions; } });
    phys.nodes.forEach(n => {
      if (n.strat !== 'REBALANCE') return;
      if (srcTooWide && n.input.step.kind === 'source') return;
      if (n.input.windowAll) return;
      add('tip', 'A parallelism change breaks the chain', `"${lbl(n.input.step)}" runs with ${n.input.p} subtasks and "${lbl(n.step)}" with ${n.p}. Flink cannot chain them, so every message is serialized and sent round-robin over the network (REBALANCE). Use the same parallelism unless you have a reason not to, such as a database that allows only a few connections.`, [n.step.uid, n.input.step.uid],
        { label: `Use parallelism ${n.input.p} for "${lbl(n.step)}"`, run: j => { const s = j.steps[idxOf(j, n.step.uid)]; s.p = n.input.p === j.parallelism ? 0 : n.input.p; } });
    });

    /* Things done well */
    const problems = issues.filter(x => x.sev !== 'tip').length;
    if (validate && !before(idxOf(job, validate.uid), HEAVY).length) add('good', 'Bad data is dropped early', 'Validation runs before any shuffle, lookup or state, so invalid messages cost almost nothing.', [validate.uid]);
    if (phys.tasks[0] && phys.tasks[0].nodes.length >= 3) add('good', `The first ${phys.tasks[0].nodes.length} steps run as one task`, 'They are chained, so messages pass between them as Java objects in the same thread, with no serialization and no network.', phys.tasks[0].nodes.map(n => n.step.uid));
    const stateful = phys.nodes.filter(n => OPS[n.step.kind].state);
    if (stateful.length && stateful.every(n => n.keyedBy)) add('good', 'All state is split by key', 'Every step that keeps state runs on a keyed stream, so the state is spread over all subtasks and grows with the cluster.', stateful.map(n => n.step.uid));
    if (steps.some(s => s.kind === 'kafka' && s.cfg.guarantee === 'eo') && job.checkpointing && steps.filter(s => s.kind === 'db').every(s => s.cfg.write === 'upsert')) add('good', 'Exactly-once results', 'Checkpoints, Kafka transactions and idempotent DB upserts together mean every message affects the output exactly once, even after failures.');
    if (steps.some(s => s.kind === 'enrich' && s.cfg.mode !== 'sync')) add('good', 'Lookups do not block', 'Async I/O keeps many lookups in flight, so a slow service does not stall the pipeline.', steps.filter(s => s.kind === 'enrich').map(s => s.uid));

    issues.sort((a, b) => SEV[a.sev] - SEV[b.sev]);
    const score = Math.max(0, 100 - issues.reduce((t, x) => t + PENALTY[x.sev], 0));
    const shuffles = phys.nodes.filter(n => n.strat && n.strat !== 'FORWARD').length;
    return { phys, issues, score, shuffles, problems };
  }

  /* ---------- Java code ---------- */
  function javaCode(job) {
    const L = ['StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();', `env.setParallelism(${job.parallelism});`,
      job.checkpointing ? 'env.enableCheckpointing(60_000);   // snapshot state + Kafka offsets every minute' : '// checkpointing is OFF: state and offsets are lost on failure', ''];
    const used = {};
    const v = base => { used[base] = (used[base] || 0) + 1; return used[base] > 1 ? base + used[base] : base; };
    let cur = null, keyed = null, type = 'String';
    const pp = s => s.p ? `.setParallelism(${s.p})` : '';
    const input = () => keyed || cur || '/* no input */ stream';
    const assign = (base, t, expr, note) => { const n = v(base); if (note) L.push(`// ${note}`); L.push(`DataStream<${t}> ${n} = ${expr};`); cur = n; keyed = null; type = t; };
    job.steps.forEach(s => {
      const c = s.cfg, name = `.name("${lbl(s)}")`;
      switch (s.kind) {
        case 'source':
          assign('raw', 'String', `env.fromSource(\n    KafkaSource.<String>builder().setTopics("${c.topic}").setGroupId("pipeline")\n        .setValueOnlyDeserializer(new SimpleStringSchema()).build(),\n    WatermarkStrategy.noWatermarks(), "${lbl(s)}")${pp(s)}`); break;
        case 'parse':
          if (c.onError === 'fail') assign('parsed', 'Order', `${input()}\n    .map(json -> MAPPER.readValue(json, Order.class))${pp(s)}`, 'a bad message throws → the job fails and restarts');
          else if (c.onError === 'skip') assign('parsed', 'Order', `${input()}\n    .flatMap(new ParseOrSkip())${pp(s)}`, 'bad messages are logged and dropped');
          else { assign('parsed', 'Order', `${input()}\n    .process(new ParseOrDeadLetter())${pp(s)}`, 'bad messages go to a side output, then to a dead-letter topic'); L.push(`${cur}.getSideOutput(BAD_JSON).sinkTo(kafkaSink("orders-dlq"));`); }
          break;
        case 'validate':
          if (c.invalid === 'drop') assign('valid', type, `${input()}.filter(o -> o.isValid())${pp(s)}`);
          else { assign('valid', type, `${input()}\n    .process(new ValidateOrDeadLetter())${pp(s)}`, 'invalid messages go to a side output, then to a dead-letter topic'); L.push(`${cur}.getSideOutput(INVALID).sinkTo(kafkaSink("orders-invalid"));`); }
          break;
        case 'watermark': {
          const d = { '1s': 'ofSeconds(1)', '5s': 'ofSeconds(5)', '30s': 'ofSeconds(30)', '2m': 'ofMinutes(2)' }[c.delay];
          assign('timed', type, `${input()}.assignTimestampsAndWatermarks(\n    WatermarkStrategy.<${type}>forBoundedOutOfOrderness(Duration.${d})\n        .withTimestampAssigner((o, ts) -> o.eventTime)\n        .withIdleness(Duration.ofMinutes(1)))`); break;
        }
        case 'keyby': {
          const n = v('byKey');
          L.push('// keyBy is not an operator: it makes the next edge HASH'); L.push(`KeyedStream<${type}, String> ${n} = ${cur || 'stream'}.keyBy(o -> o.${c.key});`);
          keyed = n; break;
        }
        case 'window': {
          const ev = c.time === 'event' ? 'EventTime' : 'ProcessingTime';
          const as = c.type === 'tumbling' ? `Tumbling${ev}Windows.of(Duration.ofMinutes(1))` : c.type === 'sliding' ? `Sliding${ev}Windows.of(Duration.ofMinutes(5), Duration.ofMinutes(1))` : `${ev}SessionWindows.withGap(Duration.ofMinutes(10))`;
          const fn = c.fn === 'incr' ? '.aggregate(new OrderStatsAgg())' : '.process(new OrderStatsWindowFn())';
          const call = keyed ? `${keyed}\n    .window(${as})` : `${input()}\n    .windowAll(${as})`;
          assign('windowed', 'OrderStats', `${call}\n    ${fn}${pp(s)}`, (keyed ? '' : '⚠ no key, so windowAll runs with parallelism 1; ') + (c.fn === 'incr' ? 'one small accumulator per key and window' : 'buffers every message until the window fires')); break;
        }
        case 'latest':
          if (!keyed) { L.push(`// ✗ "Select latest" needs keyBy first: ValueState only exists on a KeyedStream`); break; }
          assign('latest', type, `${keyed}\n    .process(new KeepLatest())${pp(s)}`, `ValueState<${type}> per key, ${c.ttl ? 'expires after 24h idle (StateTtlConfig)' : 'kept forever'}`); break;
        case 'enrich':
          if (c.mode === 'sync') assign('enriched', 'Enriched' + (type === 'OrderStats' ? 'Stats' : 'Order'), `${input()}\n    .map(new CustomerLookup())${pp(s)}`, 'one blocking call per message');
          else assign('enriched', 'Enriched' + (type === 'OrderStats' ? 'Stats' : 'Order'), `AsyncDataStream.${c.mode === 'async-ordered' ? 'orderedWait' : 'unorderedWait'}(\n    ${input()}, new AsyncCustomerLookup(), 2, TimeUnit.SECONDS, 100)${pp(s)}`);
          break;
        case 'kafka':
          L.push(`${input()}.sinkTo(KafkaSink.<${type}>builder()\n    .setBootstrapServers(BROKERS)\n    .setRecordSerializer(jsonTo("${c.topic}"))\n    .setDeliveryGuarantee(DeliveryGuarantee.${c.guarantee === 'eo' ? 'EXACTLY_ONCE)\n    .setTransactionalIdPrefix("pipeline-out")' : 'AT_LEAST_ONCE)'}\n    .build())${name}${pp(s)};`); break;
        case 'db':
          if (c.write === 'single') { L.push('// one INSERT + commit per message'); L.push(`${input()}.addSink(new InsertEachRowSink())${name}${pp(s)};`); }
          else L.push(`${input()}.addSink(JdbcSink.sink(\n    "${c.write === 'upsert' ? 'INSERT INTO orders (...) VALUES (...) ON CONFLICT (id) DO UPDATE SET ...' : 'INSERT INTO orders (...) VALUES (...)'}",\n    (ps, o) -> { /* bind fields */ },\n    JdbcExecutionOptions.builder().withBatchSize(1000).withBatchIntervalMs(200).build(),\n    connectionOptions))${name}${pp(s)};`);
          break;
      }
      L.push('');
    });
    L.push('env.execute("pipeline");');
    return L.join('\n');
  }

  /* ---------- drawing: operators grouped into tasks ---------- */
  function wrapText(t, max) {
    const words = t.split(' '), out = [];
    let line = '';
    words.forEach(w => { if ((line + ' ' + w).trim().length > max) { out.push(line); line = w; } else line = (line + ' ' + w).trim(); });
    if (line) out.push(line);
    return out.slice(0, 2);
  }
  function edgeLabel(n) {
    if (n.strat === 'HASH') return n.windowAll ? '🔀 all → 1 subtask' : `🔀 keyBy(${n.keyedBy.cfg.key})`;
    if (n.strat === 'REBALANCE') return `⇄ rebalance ${n.input.p}→${n.p}`;
    return '';
  }

  function drawOperators(wrap, job, A, ui) {
    const { nodes } = A.phys;
    wrap.innerHTML = '';
    if (!nodes.length) { wrap.appendChild(h('div', { class: 'pd-empty' }, 'Add operations from the palette above to see the pipeline.')); return; }
    /* Top-to-bottom flow, like the step list. The main stream runs down the left column. A sink placed in the
       middle of the pipeline branches off to the right. The sinks at the end share the last row. */
    const W = 210, H = 60, COLG = 64, PADX = 28, PADY = 34, G_CHAIN = 34, G_NET = 82;
    const gap = n => (n.strat && n.strat !== 'FORWARD') ? G_NET : G_CHAIN;
    const lastSpine = nodes.map(n => !n.sink).lastIndexOf(true);
    const colX = c => PADX + c * (W + COLG);
    let y = PADY - G_CHAIN, cols = 1;
    nodes.forEach((n, k) => {
      if (n.sink && k > lastSpine) return;
      n.y = y + (k === 0 ? G_CHAIN : gap(n)); n.x = colX(n.sink ? 1 : 0); n.col = n.sink ? 1 : 0;
      if (n.sink) cols = 2;
      y = n.y + H;
    });
    const terminal = nodes.filter((n, k) => n.sink && k > lastSpine);
    if (terminal.length) {
      const ty = y + (lastSpine < 0 ? G_CHAIN : Math.max(...terminal.map(gap)));
      terminal.forEach((n, c) => { n.x = colX(c); n.y = ty; n.col = c; n.term = true; });
      cols = Math.max(cols, terminal.length);
      y = ty + H;
    }
    const width = colX(cols) - COLG + PADX + 40, height = y + PADY;
    const svg = S('svg', { width, height, viewBox: `0 0 ${width} ${height}`, class: 'pd-svg' });
    const defs = S('defs', {});
    ['net', 'chain'].forEach(k => {
      const m = S('marker', { id: 'pd-arr-' + k, markerWidth: 10, markerHeight: 10, refX: 8, refY: 3, orient: 'auto' });
      m.appendChild(S('path', { d: 'M0,0 L8,3 L0,6 z', fill: k === 'net' ? '#d46b08' : '#4b5670' }));
      defs.appendChild(m);
    });
    svg.appendChild(defs);

    /* task areas: one dashed area per task and column */
    A.phys.tasks.forEach(t => {
      const col = TASK_COLORS[(t.id - 1) % TASK_COLORS.length];
      const byCol = {};
      t.nodes.forEach(n => (byCol[n.x] = byCol[n.x] || []).push(n));
      let labelled = false;
      Object.keys(byCol).map(Number).sort((a, b) => a - b).forEach(x => {
        const ns = byCol[x], y1 = Math.min(...ns.map(n => n.y)) - 9, y2 = Math.max(...ns.map(n => n.y)) + H + 9;
        svg.appendChild(S('rect', { x: x - 9, y: y1, width: W + 18, height: y2 - y1, rx: 12, fill: col, 'fill-opacity': 0.08, stroke: col, 'stroke-opacity': 0.6, 'stroke-dasharray': '5 4' }));
        svg.appendChild(S('text', { x: x - 5, y: y1 - 6, 'font-size': 11.5, 'font-weight': 700, fill: col }, labelled ? `Task ${t.id}` : `Task ${t.id} · ${t.p} subtask${t.p > 1 ? 's' : ''}`));
        labelled = true;
      });
    });

    /* edges */
    const pills = [];
    nodes.forEach(n => {
      if (!n.input) return;
      const a = n.input, net = n.strat !== 'FORWARD';
      let d, lx, ly;
      if (a.x === n.x) {
        const x = a.x + W / 2, y1 = a.y + H, y2 = n.y - 3;
        d = `M${x},${y1} L${x},${y2}`; lx = x; ly = (y1 + y2) / 2 - (net ? 4 : 0);
      } else if (n.term) {
        const x1 = a.x + W / 2, y1 = a.y + H, x2 = n.x + W / 2, y2 = n.y - 3, my = (y1 + y2) / 2;
        d = `M${x1},${y1} C${x1},${my} ${x2},${my} ${x2},${y2}`; lx = (x1 + x2) / 2; ly = my - 4;
      } else {
        const x1 = a.x + W, y1 = a.y + H / 2, x2 = n.x - 3, y2 = n.y + H / 2, mx = (x1 + x2) / 2;
        d = `M${x1},${y1} C${mx},${y1} ${mx},${y2} ${x2},${y2}`; lx = mx; ly = (y1 + y2) / 2;
      }
      svg.appendChild(S('path', { d, fill: 'none', stroke: net ? '#d46b08' : '#4b5670', 'stroke-width': net ? 2 : 1.6, 'stroke-dasharray': net ? '6 4' : '', 'marker-end': `url(#pd-arr-${net ? 'net' : 'chain'})` }));
      const t = edgeLabel(n);
      if (t) pills.push([t, lx, ly]);
    });

    /* boxes */
    nodes.forEach(n => {
      const s = n.step, K = OPS[s.kind], col = TASK_COLORS[(n.task.id - 1) % TASK_COLORS.length];
      const iss = A.issues.filter(x => x.sev !== 'good' && x.at.includes(s.uid));
      const worst = iss.length ? iss[0].sev : null;
      const g = S('g', { class: 'pd-node' + (ui.sel === s.uid ? ' sel' : ''), 'data-uid': s.uid, transform: `translate(${n.x},${n.y})` });
      g.appendChild(S('rect', { class: 'box', width: W, height: H, rx: 9, fill: '#fff', stroke: ui.sel === s.uid ? '#e6526f' : col, 'stroke-width': ui.sel === s.uid ? 3 : 1.6 }));
      g.appendChild(S('rect', { width: 5, height: H - 12, x: 0, y: 6, rx: 2, fill: col }));
      g.appendChild(S('text', { x: 14, y: 26, 'font-size': 17 }, K.icon));
      g.appendChild(S('text', { x: 40, y: 24, 'font-size': 13, 'font-weight': 600, fill: '#1f2a3d' }, K.label));
      const tags = [];
      if (K.state && n.keyedBy) tags.push(['state', '#e6f4ff', '#0958d9']);
      if (n.windowAll) tags.push(['parallelism 1!', '#fff1f0', '#cf1322']);
      if ((s.kind === 'parse' && s.cfg.onError === 'dlq') || (s.kind === 'validate' && s.cfg.invalid === 'dlq')) tags.push(['+ dead-letter', '#f6ffed', '#389e0d']);
      if (s.kind === 'enrich' && s.cfg.mode !== 'sync') tags.push(['async', '#f6ffed', '#389e0d']);
      let tx = 40;
      tags.forEach(([t, bg, fg]) => { const tw = t.length * 6 + 12; g.appendChild(S('rect', { x: tx, y: H - 24, width: tw, height: 16, rx: 8, fill: bg })); g.appendChild(S('text', { x: tx + tw / 2, y: H - 12.5, 'text-anchor': 'middle', 'font-size': 10, 'font-weight': 600, fill: fg }, t)); tx += tw + 4; });
      if (!tags.length) g.appendChild(S('text', { x: 40, y: H - 13, 'font-size': 10.5, fill: '#8c96a8', class: 'mono' }, K.api.length > 30 ? K.api.slice(0, 29) + '…' : K.api));
      if (worst) {
        const c = { bad: '#cf1322', warn: '#d48806', tip: '#1677ff' }[worst];
        g.appendChild(S('circle', { cx: W - 2, cy: 2, r: 10, fill: c }));
        g.appendChild(S('text', { x: W - 2, y: 6, 'text-anchor': 'middle', 'font-size': 11, 'font-weight': 700, fill: '#fff' }, String(iss.length)));
      }
      g.appendChild(S('title', {}, `${K.label}\n${K.api}\nparallelism ${n.p}`));
      g.addEventListener('click', () => ui.select(s.uid));
      svg.appendChild(g);
    });

    /* edge labels last, so they sit on top */
    pills.forEach(([t, lx, ly]) => {
      const tw = t.length * 6.3 + 16;
      svg.appendChild(S('rect', { x: lx - tw / 2, y: ly - 11, width: tw, height: 21, rx: 10, fill: '#fff7e6', stroke: '#fa8c16' }));
      svg.appendChild(S('text', { x: lx, y: ly + 4, 'text-anchor': 'middle', 'font-size': 11, fill: '#ad4e00', 'font-weight': 600 }, t));
    });
    wrap.appendChild(svg);
  }

  /* ---------- drawing: the job graph as the Flink Web UI would show it ---------- */
  function drawJobGraph(wrap, job, A) {
    wrap.innerHTML = '';
    const tasks = A.phys.tasks;
    if (!tasks.length) { wrap.appendChild(h('div', { class: 'pd-empty' }, 'No tasks yet.')); return; }
    const W = 220, GAP = 110, PADX = 26, PADY = 26, VG = 26;
    tasks.forEach(t => { t.layer = t.input ? t.input.layer + 1 : 0; });
    tasks.forEach(t => {
      const names = t.nodes.map(n => (OPS[n.step.kind].source ? 'Source: ' : OPS[n.step.kind].sink ? 'Sink: ' : '') + lbl(n.step));
      const lines = [];
      names.forEach((nm, i) => wrapText((i ? '→ ' : '') + nm, 30).concat([]).forEach(l => lines.push(l)));
      t.lines = lines; t.h = 40 + lines.length * 15 + 14;
    });
    const layers = [];
    tasks.forEach(t => (layers[t.layer] = layers[t.layer] || []).push(t));
    const colH = layers.map(ts => ts.reduce((a, t) => a + t.h, 0) + (ts.length - 1) * VG);
    const maxH = Math.max(...colH);
    layers.forEach((ts, li) => { let y = PADY + (maxH - colH[li]) / 2; ts.forEach(t => { t.x = PADX + li * (W + GAP); t.y = y; y += t.h + VG; }); });
    const width = PADX * 2 + layers.length * W + (layers.length - 1) * GAP, height = maxH + PADY * 2;
    const svg = S('svg', { width, height, viewBox: `0 0 ${width} ${height}`, class: 'pd-svg' });
    const defs = S('defs', {});
    const m = S('marker', { id: 'pd-jg-arr', markerWidth: 10, markerHeight: 10, refX: 8, refY: 3, orient: 'auto' });
    m.appendChild(S('path', { d: 'M0,0 L8,3 L0,6 z', fill: '#8c96a8' })); defs.appendChild(m); svg.appendChild(defs);
    tasks.forEach(t => {
      if (!t.input) return;
      const a = t.input, x1 = a.x + W, y1 = a.y + a.h / 2, x2 = t.x - 3, y2 = t.y + t.h / 2;
      svg.appendChild(S('path', { d: `M${x1},${y1} C${x1 + GAP / 2},${y1} ${x2 - GAP / 2},${y2} ${x2},${y2}`, stroke: '#8c96a8', 'stroke-width': 1.6, fill: 'none', 'marker-end': 'url(#pd-jg-arr)' }));
      const mx = (x1 + x2) / 2, my = (y1 + y2) / 2;
      svg.appendChild(S('rect', { x: mx - 38, y: my - 10, width: 76, height: 19, rx: 4, fill: '#fff', stroke: '#d9d9d9' }));
      svg.appendChild(S('text', { x: mx, y: my + 4, 'text-anchor': 'middle', 'font-size': 10.5, fill: '#595959', 'font-weight': 600 }, t.strat));
    });
    tasks.forEach(t => {
      const col = TASK_COLORS[(t.id - 1) % TASK_COLORS.length];
      const g = S('g', { transform: `translate(${t.x},${t.y})` });
      g.appendChild(S('rect', { width: W, height: t.h, rx: 4, fill: '#fff', stroke: '#c9ced8' }));
      g.appendChild(S('rect', { width: W, height: 4, fill: col }));
      g.appendChild(S('text', { x: 10, y: 22, 'font-size': 11, fill: '#8c8c8c' }, `Task ${t.id}`));
      g.appendChild(S('text', { x: W - 10, y: 22, 'font-size': 11, fill: '#8c8c8c', 'text-anchor': 'end' }, `Parallelism: ${t.p}`));
      t.lines.forEach((l, k) => g.appendChild(S('text', { x: 10, y: 42 + k * 15, 'font-size': 12, fill: '#262626', 'font-weight': k === 0 ? 600 : 400 }, l)));
      svg.appendChild(g);
    });
    wrap.appendChild(svg);
  }

  /* ---------- explanation of one step ---------- */
  function aboutStep(job, A, id) {
    const s = job.steps.find(x => x.uid === id);
    if (!s) return null;
    const K = OPS[s.kind], n = A.phys.nodes.find(x => x.step.uid === id);
    let chain;
    if (s.kind === 'keyby') {
      const nxt = A.phys.nodes.find(x => x.keyedBy === s);
      chain = nxt ? `The edge into "${lbl(nxt.step)}" becomes HASH, so "${lbl(nxt.step)}" starts a new task (Task ${nxt.task.id}).` : 'No step after it uses the key.';
    } else if (!n.input) chain = `First operator: it starts Task ${n.task.id}.`;
    else if (n.strat === 'FORWARD') chain = `Chained into Task ${n.task.id} together with "${lbl(n.input.step)}". Both have the same parallelism (${n.p}) and a FORWARD edge, so messages are handed over as Java objects in the same thread, with no serialization.`;
    else if (n.windowAll) chain = `Starts Task ${n.task.id} with parallelism 1. A window without a key collects all messages on a single subtask.`;
    else if (n.strat === 'HASH') chain = `Starts Task ${n.task.id}. The keyBy("${n.keyedBy.cfg.key}") before it makes a HASH edge: each message is serialized and sent over the network to the subtask that owns its key.`;
    else chain = `Starts Task ${n.task.id}. The parallelism changes from ${n.input.p} to ${n.p}, so Flink spreads messages round-robin over the network (REBALANCE).`;
    return h('div', { class: 'pd-about' },
      h('div', { class: 'row', style: { gap: '8px' } }, h('b', null, `${K.icon} ${K.label}`), h('code', null, K.api)),
      h('div', null, K.what),
      h('div', { class: 'pd-chain' }, h('b', null, 'In Flink: '), chain));
  }

  /* ---------- the view ---------- */
  FA.views.designer = function (main) {
    const store = FA.store;
    let job;
    if (store.state.designer) {
      job = JSON.parse(JSON.stringify(store.state.designer));
      job.steps.forEach(s => { s.uid = uid++; s.cfg = Object.assign({}, OPS[s.kind].defaults, s.cfg); });
    } else job = PRESETS.naive.make();
    let undo = null, tab = 'ops', dragging = null;
    const ui = { sel: null, open: null, select: null };

    const c = h('div', { class: 'container', style: { maxWidth: '1400px' } });
    const presetSel = h('select', { onchange: e => { const p = PRESETS[e.target.value]; if (!p) return; undo = clone(); job = p.make(); ui.sel = ui.open = null; e.target.value = ''; refresh(); } },
      h('option', { value: '' }, 'Load an example…'), Object.entries(PRESETS).map(([k, p]) => h('option', { value: k }, p.label)));
    const undoBtn = h('button', { class: 'btn', onclick: () => { if (!undo) return; job = undo; undo = null; refresh(); } }, '↶ Undo');
    const optBtn = h('button', { class: 'btn primary', onclick: optimiseAll }, '✨ Fix everything');
    c.appendChild(h('div', { class: 'lesson-head', style: { marginBottom: '10px', alignItems: 'flex-start' } },
      h('div', null, h('h1', { style: { margin: 0 } }, '🧩 Pipeline Designer'),
        h('div', { class: 'muted' }, 'Build a streaming pipeline from everyday operations. See how Flink chains them into tasks, and get advice on what to improve.')),
      h('div', { class: 'row' }, presetSel, undoBtn, optBtn)));
    c.appendChild(h('div', { class: 'pd-how' },
      h('span', null, h('b', null, '1'), ' Click or drag operations into your pipeline'),
      h('span', null, h('b', null, '2'), ' Click a step to change its settings'),
      h('span', null, h('b', null, '3'), ' Read the suggestions and press “Fix it”')));

    const palette = h('div', { class: 'pd-palette' });
    ORDER.forEach(kind => {
      const K = OPS[kind];
      const chip = h('button', { class: 'pd-chip' + (K.sink ? ' sink' : K.source ? ' source' : ''), draggable: 'true', title: K.what,
        onclick: () => addStep(kind) }, h('span', null, K.icon), K.label);
      chip.addEventListener('dragstart', e => { dragging = { add: kind }; e.dataTransfer.setData('text/plain', kind); e.dataTransfer.effectAllowed = 'copy'; });
      chip.addEventListener('dragend', () => { dragging = null; clearDrop(); });
      palette.appendChild(chip);
    });
    c.appendChild(h('div', { class: 'card pd-palette-card' }, h('div', { class: 'pd-h' }, 'Operations'), palette));

    const left = h('div'), right = h('div');
    c.appendChild(h('div', { class: 'pd-grid' }, left, right));
    main.appendChild(c);

    /* job settings + step list */
    const settings = h('div', { class: 'card pd-settings' });
    const list = h('div', { class: 'pd-list' });
    left.append(settings, h('div', { class: 'card' }, h('div', { class: 'pd-h' }, 'Your pipeline', h('span', { class: 'muted', style: { fontWeight: 400, fontSize: '12px' } }, 'drag to reorder')), list));

    /* right: metrics, picture, about, suggestions */
    const metrics = h('div', { class: 'pd-metrics' });
    const tabs = h('div', { class: 'tabs' });
    const view = h('div');
    const about = h('div');
    const advice = h('div', { class: 'card' });
    right.append(metrics, h('div', { class: 'card' }, tabs, view, about), advice);

    function clone() { return JSON.parse(JSON.stringify(job)); }
    function addStep(kind, at) {
      undo = clone();
      const s = mk(kind);
      if (at === undefined) {
        if (OPS[kind].source) at = 0;
        else if (OPS[kind].sink) at = job.steps.length;
        else { at = job.steps.length; while (at > 0 && OPS[job.steps[at - 1].kind].sink) at--; }
      }
      insertAt(job, at, s);
      ui.sel = ui.open = s.uid;
      refresh();
    }

    function buildSettings() {
      settings.innerHTML = '';
      const num = (label, key, min, max) => {
        const i = h('input', { type: 'number', min, max, value: job[key] });
        i.addEventListener('change', () => { const v = parseInt(i.value, 10); if (v >= min && v <= max) { undo = clone(); job[key] = v; refresh(); } else i.value = job[key]; });
        return h('label', { class: 'f' }, label, i);
      };
      const cb = h('input', { type: 'checkbox', checked: job.checkpointing });
      cb.addEventListener('change', () => { undo = clone(); job.checkpointing = cb.checked; refresh(); });
      settings.append(h('div', { class: 'pd-h' }, 'Job settings'),
        h('div', { class: 'pd-set-row' }, num('Parallelism', 'parallelism', 1, 64), num('Kafka partitions', 'partitions', 1, 128),
          h('label', { class: 'row', style: { gap: '6px', fontSize: '13px', alignSelf: 'end', paddingBottom: '6px' } }, cb, 'Checkpointing')));
    }

    function summary(s) {
      const K = OPS[s.kind];
      return (K.fields || []).map(([k, , type, opts]) => {
        if (type === 'text') return s.cfg[k];
        if (type === 'check') return s.cfg[k] ? 'TTL 24h' : 'no TTL';
        const o = opts.find(x => x[0] === s.cfg[k]); return o ? o[1] : s.cfg[k];
      }).concat(s.p ? [`parallelism ${s.p}`] : []).join(' · ');
    }

    function buildList(A) {
      list.innerHTML = '';
      if (!job.steps.length) list.appendChild(h('div', { class: 'pd-empty' }, 'Empty. Click an operation above to start.'));
      job.steps.forEach((s, i) => {
        const K = OPS[s.kind];
        const n = A.phys.nodes.find(x => x.step.uid === s.uid);
        const iss = A.issues.filter(x => x.sev !== 'good' && x.at.includes(s.uid));
        const worst = iss.length ? iss[0].sev : '';
        const card = h('div', { class: `pd-step ${worst}${ui.sel === s.uid ? ' sel' : ''}`, draggable: 'true', 'data-uid': s.uid });
        const color = n ? TASK_COLORS[(n.task.id - 1) % TASK_COLORS.length] : '#56627e';
        card.style.borderLeftColor = color;
        const head = h('div', { class: 'pd-sh', onclick: () => { ui.open = ui.open === s.uid ? null : s.uid; ui.sel = s.uid; refresh(false); } },
          h('span', { class: 'pd-grip', title: 'Drag to move' }, '⋮⋮'),
          h('span', { class: 'pd-ico' }, K.icon),
          h('div', { class: 'pd-sl' }, h('div', { class: 'pd-sn' }, `${i + 1}. ${K.label}`), h('div', { class: 'pd-ss' }, summary(s) || K.api)),
          n ? h('span', { class: 'pd-task', style: { color, borderColor: color } }, `T${n.task.id}`) : h('span', { class: 'pd-task', title: 'keyBy has no box of its own: it changes the next edge' }, 'edge'),
          iss.length ? h('span', { class: 'pd-dot ' + worst, title: iss.map(x => x.title).join('\n') }, iss.length) : null,
          h('span', { class: 'tools' },
            h('button', { class: 'iconbtn', title: 'Move up', onclick: e => { e.stopPropagation(); if (i > 0) { undo = clone(); [job.steps[i - 1], job.steps[i]] = [job.steps[i], job.steps[i - 1]]; refresh(); } } }, '↑'),
            h('button', { class: 'iconbtn', title: 'Move down', onclick: e => { e.stopPropagation(); if (i < job.steps.length - 1) { undo = clone(); [job.steps[i + 1], job.steps[i]] = [job.steps[i], job.steps[i + 1]]; refresh(); } } }, '↓'),
            h('button', { class: 'iconbtn', title: 'Remove', onclick: e => { e.stopPropagation(); undo = clone(); job.steps.splice(i, 1); refresh(); } }, '✕')));
        card.appendChild(head);
        if (ui.open === s.uid) {
          const body = h('div', { class: 'pd-cfg' });
          (K.fields || []).forEach(([k, label, type, opts]) => {
            let input;
            if (type === 'select') { input = h('select', null, opts.map(([v, t]) => h('option', { value: v, selected: s.cfg[k] === v }, t))); input.addEventListener('change', () => { undo = clone(); s.cfg[k] = input.value; refresh(); }); }
            else if (type === 'check') { input = h('input', { type: 'checkbox', checked: !!s.cfg[k] }); input.addEventListener('change', () => { undo = clone(); s.cfg[k] = input.checked; refresh(); }); return body.appendChild(h('label', { class: 'row pd-full', style: { gap: '6px', fontSize: '13px' } }, input, label)); }
            else { input = h('input', { type: 'text', value: s.cfg[k] }); input.addEventListener('change', () => { if (!input.value.trim()) return; undo = clone(); s.cfg[k] = input.value.trim().replace(/[^\w.-]/g, ''); refresh(); }); }
            body.appendChild(h('label', { class: 'f pd-full' }, label, input));
          });
          if (s.kind !== 'keyby') {
            const p = h('input', { type: 'number', min: 0, max: 64, value: s.p || '', placeholder: `job default (${job.parallelism})` });
            p.style.width = '100%';
            p.addEventListener('change', () => { const v = parseInt(p.value, 10); undo = clone(); s.p = v > 0 ? Math.min(v, 64) : 0; refresh(); });
            body.appendChild(h('label', { class: 'f' }, 'Parallelism (subtasks)', p));
          }
          card.appendChild(body);
        }
        card.addEventListener('dragstart', e => { dragging = { move: s.uid }; e.dataTransfer.setData('text/plain', String(s.uid)); e.dataTransfer.effectAllowed = 'move'; card.classList.add('dragging'); });
        card.addEventListener('dragend', () => { dragging = null; card.classList.remove('dragging'); clearDrop(); });
        card.addEventListener('mouseenter', () => highlight([s.uid]));
        card.addEventListener('mouseleave', () => highlight([]));
        list.appendChild(card);
      });
    }

    /* drag & drop into the list */
    function dropIndex(y) {
      const cards = [...list.querySelectorAll('.pd-step')];
      for (let i = 0; i < cards.length; i++) { const r = cards[i].getBoundingClientRect(); if (y < r.top + r.height / 2) return i; }
      return cards.length;
    }
    function clearDrop() { list.querySelectorAll('.drop-before,.drop-after').forEach(x => x.classList.remove('drop-before', 'drop-after')); }
    list.addEventListener('dragover', e => {
      if (!dragging) return;
      e.preventDefault();
      clearDrop();
      const i = dropIndex(e.clientY), cards = list.querySelectorAll('.pd-step');
      if (cards[i]) cards[i].classList.add('drop-before'); else if (cards.length) cards[cards.length - 1].classList.add('drop-after');
    });
    list.addEventListener('drop', e => {
      if (!dragging) return;
      e.preventDefault();
      const i = dropIndex(e.clientY);
      clearDrop();
      if (dragging.add) addStep(dragging.add, i);
      else {
        const from = idxOf(job, dragging.move); if (from < 0) return;
        undo = clone();
        const [s] = job.steps.splice(from, 1);
        job.steps.splice(i > from ? i - 1 : i, 0, s);
        refresh();
      }
      dragging = null;
    });

    function highlight(uids) {
      c.querySelectorAll('[data-uid]').forEach(el => el.classList.toggle('hl', uids.includes(+el.getAttribute('data-uid'))));
    }

    function buildMetrics(A) {
      const grade = A.score >= 90 ? ['ok', 'Great'] : A.score >= 70 ? ['info', 'Good'] : A.score >= 45 ? ['warn', 'Needs work'] : ['bad', 'Risky'];
      const ops = A.phys.nodes.length;
      const m = (v, k, hint) => h('div', { class: 'metric', title: hint }, h('div', { class: 'v' }, v), h('div', { class: 'k' }, k));
      metrics.innerHTML = '';
      metrics.append(
        h('div', { class: 'metric pd-score ' + grade[0] }, h('div', { class: 'v' }, `${A.score}`, h('span', null, '/100')), h('div', { class: 'k' }, `Design score · ${grade[1]}`)),
        m(ops, 'Operators', 'Boxes in your pipeline, not counting keyBy (it is an edge, not an operator)'),
        m(A.phys.tasks.length, 'Flink tasks', 'Operators that are chained together run as one task. Fewer tasks means less serialization.'),
        m(A.shuffles, 'Network shuffles', 'Edges where messages are serialized and sent between subtasks (HASH or REBALANCE)'),
        m(A.phys.nodes.filter(n => OPS[n.step.kind].state).length, 'Stateful steps', 'Steps that keep data in Flink state and in checkpoints'));
    }

    function buildTabs(A) {
      tabs.innerHTML = '';
      [['ops', 'How it chains'], ['graph', 'Flink Web UI job graph'], ['code', 'Java code']].forEach(([k, t]) =>
        tabs.appendChild(h('button', { class: tab === k ? 'on' : '', onclick: () => { tab = k; buildTabs(A); buildView(A); } }, t)));
    }
    function buildView(A) {
      view.innerHTML = '';
      if (tab === 'code') { view.appendChild(h('pre', { class: 'pd-code' }, h('code', null, javaCode(job)))); return; }
      const wrap = h('div', { class: 'pd-canvas' });
      view.appendChild(wrap);
      if (tab === 'ops') {
        drawOperators(wrap, job, A, ui);
        view.appendChild(h('div', { class: 'pd-legend' },
          h('span', null, h('i', { class: 'sw-task' }), 'Dashed area = one Flink task (operators chained together)'),
          h('span', null, h('i', { class: 'sw-chain' }), 'Solid arrow = chained: same thread, no serialization'),
          h('span', null, h('i', { class: 'sw-net' }), 'Dashed arrow = network shuffle')));
      } else {
        drawJobGraph(wrap, job, A);
        view.appendChild(h('div', { class: 'muted', style: { fontSize: '12.5px', marginTop: '8px' } }, 'This is the picture the Flink Web UI shows for your job. Each box is a task, and the names inside it are the chained operators. keyBy never shows as a box: it only shows up as a HASH edge.'));
      }
    }

    function buildAdvice(A) {
      advice.innerHTML = '';
      const todo = A.issues.filter(x => x.sev !== 'good'), good = A.issues.filter(x => x.sev === 'good');
      advice.appendChild(h('div', { class: 'pd-h' }, `Suggestions (${todo.length})`,
        todo.some(x => x.fix) ? h('button', { class: 'btn sm', onclick: optimiseAll }, '✨ Fix everything') : null));
      if (!todo.length) advice.appendChild(h('div', { class: 'pd-sug good' }, h('div', { class: 'pd-st' }, '🎉 No problems found. This pipeline follows good Flink practice.')));
      const ICON = { bad: '⛔', warn: '⚠️', tip: '💡', good: '✅' }, NAME = { bad: 'Will not work', warn: 'Should fix', tip: 'Could be better', good: 'Done well' };
      todo.concat(good).forEach(x => {
        const el = h('div', { class: 'pd-sug ' + x.sev },
          h('div', { class: 'pd-st' }, h('span', null, ICON[x.sev]), h('span', null, x.title), h('span', { class: 'pd-sev' }, NAME[x.sev])),
          h('div', { class: 'pd-sb' }, x.body),
          x.fix ? h('div', { style: { marginTop: '8px' } }, h('button', { class: 'btn sm', onclick: () => { undo = clone(); x.fix.run(job); refresh(); FA.toast('Applied: ' + FA.esc(x.fix.label)); } }, '🛠 Fix it: ' + x.fix.label)) : null);
        el.addEventListener('mouseenter', () => highlight(x.at));
        el.addEventListener('mouseleave', () => highlight([]));
        advice.appendChild(el);
      });
    }

    function optimiseAll() {
      const before = analyze(job);
      if (!before.issues.some(x => x.fix && x.sev !== 'good')) { FA.toast('Nothing to fix 🎉'); return; }
      undo = clone();
      const seen = {};
      for (let k = 0; k < 40; k++) {
        const next = analyze(job).issues.find(x => x.fix && x.sev !== 'good');
        if (!next) break;
        const key = next.title + next.at.join(',');
        seen[key] = (seen[key] || 0) + 1;
        if (seen[key] > 2) break;
        next.fix.run(job);
      }
      const after = analyze(job);
      refresh();
      FA.toast(`Score ${before.score} → ${after.score} · tasks ${before.phys.tasks.length} → ${after.phys.tasks.length} · shuffles ${before.shuffles} → ${after.shuffles}. Press Undo to compare.`, 5200);
    }

    ui.select = id => { ui.sel = id; ui.open = id; refresh(false); const card = list.querySelector(`[data-uid="${id}"]`); if (card) card.scrollIntoView({ block: 'nearest', behavior: 'smooth' }); };

    function refresh(save) {
      const A = analyze(job);
      if (ui.sel && !job.steps.some(s => s.uid === ui.sel)) ui.sel = ui.open = null;
      buildSettings(); buildList(A); buildMetrics(A); buildTabs(A); buildView(A); buildAdvice(A);
      about.innerHTML = '';
      const ab = ui.sel ? aboutStep(job, A, ui.sel) : null;
      about.appendChild(ab || h('div', { class: 'pd-about muted' }, 'Click any box or step to see what it does and why Flink did or did not chain it.'));
      undoBtn.disabled = !undo;
      if (save !== false) {
        store.state.designer = job;
        store.save();
        const ch = store.state.challenges || (store.state.challenges = {});
        if (!ch['designer-clean'] && A.problems === 0 && job.steps.length >= 6 && job.steps.some(s => OPS[s.kind].state)) {
          ch['designer-clean'] = true;
          store.addXp(50, 'Clean pipeline design');
        }
      }
    }
    refresh(false);
  };
})(window.FA);
