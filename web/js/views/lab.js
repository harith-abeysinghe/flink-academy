/* Pipeline Lab: build a job, watch it run on a simulated cluster with a Flink-style dashboard */
(function (FA) {
  'use strict';
  const h = FA.h;
  let uid = 1;
  const op = (kind, p, extra) => Object.assign({ id: uid++, kind, p, name: FA.Sim.KINDS[kind].defName, cost: FA.Sim.KINDS[kind].cost, sel: FA.Sim.KINDS[kind].sel, part: 'auto', group: '', chain: 'auto' }, extra || {});

  FA.labPresets = {
    classic: () => ({ cluster: { tms: 2, slotsPerTm: 2, coresPerTm: 4, sourceRate: 20000, chaining: true, checkpointing: true, unaligned: false, maxParallelism: 0 },
      ops: [op('source', 2, { name: 'Kafka orders' }), op('map', 2, { name: 'Parse JSON' }), op('filter', 2, { name: 'Valid orders' }), op('keyby', 4, { name: 'keyBy(customerId)', skew: 0 }), op('window', 4, { name: 'Tumbling 1 min' }), op('sink', 4, { name: 'Kafka summaries' })] }),
    stateless: () => ({ cluster: { tms: 1, slotsPerTm: 4, coresPerTm: 4, sourceRate: 30000, chaining: true, checkpointing: true },
      ops: [op('source', 4, { name: 'Kafka clicks' }), op('map', 4, { name: 'Enrich' }), op('filter', 4, { name: 'Bots out' }), op('sink', 4, { name: 'Kafka clean' })] }),
    beamish: () => ({ cluster: { tms: 2, slotsPerTm: 4, coresPerTm: 4, sourceRate: 15000, chaining: true, checkpointing: true },
      ops: [op('source', 4, { name: 'KafkaIO.Read' }), op('map', 4, { name: 'ParDo(ParseFn)' }), op('keyby', 4, { name: 'WithKeys' }), op('reduce', 4, { name: 'GroupByKey + Combine.perKey' }), op('map', 4, { name: 'ParDo(FormatFn)' }), op('sink', 4, { name: 'KafkaIO.Write' })] }),
    broadcast: () => ({ cluster: { tms: 2, slotsPerTm: 2, coresPerTm: 4, sourceRate: 5000, chaining: true, checkpointing: true },
      ops: [op('source', 2, { name: 'Rules topic' }), op('map', 4, { name: 'Apply rule', part: 'broadcast' }), op('sink', 4, { name: 'Out' })] })
  };

  FA.labChallenges = [
    { id: 'fit', title: 'Make it fit the cluster', xp: 60, story: 'Your team set parallelism 6 everywhere, but the cluster has 2 TaskManagers × 2 slots. The job is stuck: NoResourceAvailableException.',
      setup: () => { const m = FA.labPresets.classic(); m.ops.forEach(o => o.p = 6); m.ops[0].p = 6; return m; },
      goals: [['Job status is RUNNING', r => r.status === 'RUNNING'], ['Keyed window parallelism is at least 4', (r, m) => m.ops.filter(o => o.kind === 'window').every(o => o.p >= 4)], ['Throughput ≥ 99% of the source rate', r => r.throughput >= r.sourceRate * 0.99]],
      hint: 'Slots needed = max parallelism in the slot sharing group. Either add TaskManagers/slots or lower the parallelism of the non-keyed part.' },
    { id: 'sink', title: 'Kill the backpressure', xp: 80, story: 'The JDBC sink is slow (150 µs/record). The source rate is 40k rec/s and everything upstream is black (backpressured).',
      setup: () => ({ cluster: { tms: 2, slotsPerTm: 8, coresPerTm: 8, sourceRate: 40000, chaining: true, checkpointing: true },
        ops: [op('source', 4, { name: 'Kafka payments' }), op('map', 4, { name: 'Validate' }), op('sink', 2, { name: 'JDBC upsert', cost: 150 })] }),
      goals: [['No task with HIGH or LOW backpressure (≤10%)', r => r.status === 'RUNNING' && r.vertices.every(v => v.bpMax <= 0.1)], ['Throughput ≥ 99% of the source rate', r => r.throughput >= r.sourceRate * 0.99]],
      hint: 'Find the red (busy) task right after the black ones. That is the bottleneck. Give it more parallel subtasks. 150 µs/record means about 6,600 rec/s per subtask.' },
    { id: 'chain', title: 'One chain to rule them all', xp: 70, story: 'This stateless job ships every record over the network 3 times. Make it a single chained task (one box in the UI).',
      setup: () => ({ cluster: { tms: 1, slotsPerTm: 4, coresPerTm: 4, sourceRate: 20000, chaining: true, checkpointing: true },
        ops: [op('source', 4, { name: 'Kafka' }), op('map', 4, { name: 'Parse' }), op('filter', 2, { name: 'Filter' }), op('map', 4, { name: 'Enrich', part: 'rebalance' }), op('sink', 4, { name: 'Kafka out', chain: 'disable' })] }),
      goals: [['Exactly 1 task (vertex) in the job graph', r => r.status === 'RUNNING' && r.vertices.length === 1], ['All operators still present (5)', (r, m) => m.ops.length === 5]],
      hint: 'Chaining needs FORWARD edges, equal parallelism, the same slot sharing group and no disableChaining()/startNewChain(). Partitioning and chaining are under "More settings" on each operator.' },
    { id: 'hot', title: 'Hot key on Black Friday', xp: 90, story: '70% of the traffic belongs to one customer. One window subtask is 100% busy while its siblings are idle, and adding parallelism does not help.',
      setup: () => ({ cluster: { tms: 2, slotsPerTm: 4, coresPerTm: 8, sourceRate: 60000, chaining: true, checkpointing: true },
        ops: [op('source', 4, { name: 'Kafka orders' }), op('map', 4, { name: 'Parse' }), op('keyby', 8, { name: 'keyBy(customerId)', skew: 0.7 }), op('window', 8, { name: 'Tumbling 1 min', cost: 30 }), op('sink', 8, { name: 'Out' })] }),
      goals: [['Throughput ≥ 99% of the source rate', r => r.throughput >= r.sourceRate * 0.99], ['Hottest window subtask busy < 80%', r => r.status === 'RUNNING' && r.vertices.filter(v => v.ops.some(o => o.kind === 'window')).every(v => v.busyMax < 0.8)]],
      hint: 'Parallelism cannot split ONE key. Use local pre-aggregation (two-phase aggregation) on the keyBy so the hot key is reduced before the shuffle. Tick "Pre-aggregate" on the keyBy.' },
    { id: 'global', title: 'The GLOBAL trap', xp: 60, story: 'Someone added .global() before an expensive enrichment. Parallelism 4, but only subtask #1 does any work.',
      setup: () => ({ cluster: { tms: 1, slotsPerTm: 4, coresPerTm: 4, sourceRate: 20000, chaining: true, checkpointing: true },
        ops: [op('source', 4, { name: 'Kafka' }), op('async', 4, { name: 'Enrich', cost: 120, part: 'global' }), op('sink', 4, { name: 'Out' })] }),
      goals: [['Throughput ≥ 99% of the source rate', r => r.throughput >= r.sourceRate * 0.99], ['No GLOBAL edge left', r => r.real.every(o => !o.edge || o.edge.strat !== 'GLOBAL')]],
      hint: 'GLOBAL sends everything to subtask 0 of the downstream operator. Open "More settings" on Enrich and set "Incoming partitioning" to auto or rebalance(), and make sure there are enough subtasks.' },
    { id: 'cpu', title: 'Slots are not CPUs', xp: 80, story: '1 TaskManager with 8 slots but only 2 cores. Every slot has heavy work, the CPU is oversubscribed and throughput collapses.',
      setup: () => ({ cluster: { tms: 1, slotsPerTm: 8, coresPerTm: 2, sourceRate: 50000, chaining: true, checkpointing: true },
        ops: [op('source', 8, { name: 'Kafka' }), op('map', 8, { name: 'Heavy parse', cost: 40 }), op('sink', 8, { name: 'Out' })] }),
      goals: [['No TaskManager uses more CPU than it has', r => r.status === 'RUNNING' && r.cpuDemand.every(d => d <= r.cl.coresPerTm + 1e-6)], ['Throughput ≥ 99% of the source rate', r => r.throughput >= r.sourceRate * 0.99]],
      hint: 'Slots isolate managed memory, NOT CPU. Add TaskManagers, or raise the cores under "Advanced cluster settings" (a common rule of thumb is about 1 slot per core).' },
    { id: 'isolate', title: 'Isolate the slow I/O operator', xp: 60, story: 'Put the async enrichment into its own slot sharing group "io", so it gets dedicated slots, while keeping the job runnable.',
      setup: () => ({ cluster: { tms: 2, slotsPerTm: 2, coresPerTm: 4, sourceRate: 8000, chaining: true, checkpointing: true },
        ops: [op('source', 2, { name: 'Kafka' }), op('async', 2, { name: 'AsyncEnrich(REST)', cost: 100 }), op('sink', 2, { name: 'Out' })] }),
      goals: [['Async operator in slot sharing group "io"', (r, m) => m.ops.filter(o => o.kind === 'async').every(o => o.group === 'io')], ['Job status is RUNNING', r => r.status === 'RUNNING'], ['Throughput ≥ 99% of the source rate', r => r.throughput >= r.sourceRate * 0.99]],
      hint: 'Type io in "Slot sharing group" under "More settings" on the async operator. A new group needs its OWN slots: required = max p in "default" + max p in "io". Check the Slots tab.' }
  ];

  /* Plain-language summary of a simulation result: what is happening and what to try next. */
  function explain(res, model, inChallenge) {
    const cl = res.cl, fmt = FA.fmt;
    const short = v => FA.SimView.shortName(v.name);
    if (res.errors.length) {
      const e = res.errors[0];
      if (/NoResourceAvailable/.test(e)) return { sev: 'bad', head: '❌ The job cannot start: there are not enough slots',
        text: `Each parallel copy (subtask) of a box needs a slot. This job needs ${res.slotsRequired} slots, but the cluster has only ${res.slotsAvailable} (${cl.tms} TaskManager${cl.tms > 1 ? 's' : ''} × ${cl.slotsPerTm} slots).`,
        tip: 'Add TaskManagers or slots in the Cluster box, or lower the parallelism of the operator with the highest number.', raw: e };
      if (/keyed operation/.test(e)) return { sev: 'bad', head: '❌ A keyed operator has no keyBy before it', text: 'Windows, reduces and keyed process functions keep state per key. They only work on a keyed stream.', tip: 'Add a "keyBy" operator directly before it.', raw: e };
      if (/Forward partitioning/.test(e)) return { sev: 'bad', head: '❌ forward() needs the same parallelism on both sides', text: 'forward() sends subtask 1 to subtask 1, subtask 2 to subtask 2, and so on. That only works when both operators have the same parallelism.', tip: 'Make the two parallelisms equal, or set "Incoming partitioning" back to auto.', raw: e };
      return { sev: 'bad', head: '❌ This is not a valid Flink program', text: e, tip: null, raw: null };
    }
    const opCount = model.ops.filter(o => !FA.Sim.KINDS[o.kind].pseudo).length;
    const intro = `${opCount} operators run as ${res.vertices.length} box${res.vertices.length > 1 ? 'es' : ''} (tasks), using ${res.slotsRequired} of ${res.slotsAvailable} slots.`;
    const hotCpu = res.cpuDemand.findIndex(d => d > cl.coresPerTm + 1e-6);
    if (res.limited && res.bottleneck >= 0) {
      const v = res.vertices[res.bottleneck];
      const busy = v.sub.map(s => s.busy), spread = Math.max(...busy) - Math.min(...busy);
      const global = v.inEdge && v.inEdge.strat === 'GLOBAL';
      const text = `Kafka sends ${fmt(res.sourceRate)} messages/s, but the job handles only ${fmt(res.throughput)}/s, so the backlog in Kafka grows by ${fmt(res.lagGrowth)} every second. The slowest box is "${short(v)}" (🔥, red = busy).${res.bottleneck > 0 ? ' The boxes before it turn black: they are waiting for it (backpressure).' : ''}`;
      let tip;
      if (global) tip = `A global() edge sends every message to subtask #1 of "${short(v)}", so the other subtasks do nothing. Open "More settings" on that operator and set "Incoming partitioning" back to auto.`;
      else if (v.p > 1 && spread > 0.5) tip = `One subtask of "${short(v)}" does almost all the work: a hot key. More parallelism does not help, because one key always goes to one subtask. Tick "Pre-aggregate" on the keyBy to combine messages before the shuffle.`;
      else if (hotCpu >= 0) tip = `TaskManager ${hotCpu + 1} needs ${res.cpuDemand[hotCpu].toFixed(1)} CPU cores but has only ${cl.coresPerTm}. Slots do not come with their own CPU. Add TaskManagers, or raise "CPU cores per TM" under Advanced cluster settings.`;
      else tip = `Give "${short(v)}" more parallel subtasks: press + on its operator. You may need more slots too.`;
      return { sev: 'warn', head: '🐢 The job is falling behind', text, tip };
    }
    if (hotCpu >= 0) return { sev: 'warn', head: '⚠️ Running, but the CPU is overloaded', text: `TaskManager ${hotCpu + 1} needs ${res.cpuDemand[hotCpu].toFixed(1)} cores but has ${cl.coresPerTm}. ${intro}`, tip: 'Slots do not isolate CPU. Add TaskManagers or cores.' };
    return { sev: 'ok', head: '✅ Healthy: the job keeps up',
      text: `It handles all ${fmt(res.sourceRate)} messages/s from Kafka. ${intro}`,
      tip: res.warnings[0] || (inChallenge ? 'Check the goals above: any that are not ticked yet still need work.' : 'Raise "Messages/s from Kafka" until a box turns red, or pick a challenge below.') };
  }

  FA.views.lab = function (main, challengeId) {
    const store = FA.store;
    const challenge = challengeId ? FA.labChallenges.find(c => c.id === challengeId) : null;
    let model;
    if (challenge) model = challenge.setup();
    else if (store.state.labSaved) { model = JSON.parse(JSON.stringify(store.state.labSaved)); model.ops.forEach(o => { o.id = uid++; }); }
    else model = FA.labPresets.classic();
    let selected = -1, tab = 'subtasks', codeLang = 'java', res = null;
    const openMore = new Set(), advOpen = { v: false };

    const c = h('div', { class: 'container', style: { maxWidth: '1400px' } });
    c.appendChild(h('div', { class: 'lesson-head', style: { marginBottom: '8px', alignItems: 'flex-start' } },
      h('div', null, h('h1', { style: { margin: 0 } }, challenge ? `🎯 ${challenge.title}` : '🧪 Pipeline Lab'),
        h('div', { class: 'muted' }, challenge ? challenge.story : 'A pretend Flink cluster. Change one number, then see how the job reacts, just like in the real Flink dashboard.')),
      h('div', { class: 'row' },
        challenge ? h('a', { class: 'btn', href: '#/lab' }, '← Back to free play') : h('select', {
          onchange: e => { if (!e.target.value) return; model = FA.labPresets[e.target.value](); selected = -1; openMore.clear(); buildEditor(); update(); e.target.value = ''; }
        }, h('option', { value: '' }, 'Load an example…'), h('option', { value: 'classic' }, 'Kafka → keyBy → window'), h('option', { value: 'stateless' }, 'Stateless ETL (one chain)'), h('option', { value: 'beamish' }, 'Beam-style pipeline'), h('option', { value: 'broadcast' }, 'Broadcast edge')),
        h('button', { class: 'btn', onclick: () => { model = challenge ? challenge.setup() : FA.labPresets.classic(); selected = -1; openMore.clear(); buildEditor(); update(); } }, '↺ Reset'))));
    c.appendChild(h('div', { class: 'pd-how' },
      h('span', null, h('b', null, '1'), ' Change the parallelism (−/+) or the cluster on the left'),
      h('span', null, h('b', null, '2'), ' Read “What is happening”'),
      h('span', null, h('b', null, '3'), ' Click a box to see its subtasks')));

    const left = h('div'), right = h('div');
    c.appendChild(h('div', { class: 'lab' }, left, right));
    main.appendChild(c);

    /* ---------- editor ---------- */
    function num(label, obj, key, attrs, rebuild) {
      const inp = h('input', Object.assign({ type: 'number', value: obj[key] }, attrs || {}));
      inp.addEventListener('input', () => { const v = parseFloat(inp.value); if (!isNaN(v)) { obj[key] = v; update(); } });
      if (rebuild) inp.addEventListener('change', buildEditor);
      return h('label', { class: 'f' }, label, inp);
    }
    function stepper(obj, key, min, max) {
      const inp = h('input', { type: 'number', value: obj[key], min, max, class: 'lab-num', title: 'Parallelism: how many parallel copies (subtasks) run' });
      const set = v => { v = Math.max(min, Math.min(max, v | 0)); obj[key] = v; inp.value = v; if (inp.parentNode && inp.parentNode.nextSibling) inp.parentNode.nextSibling.textContent = v === 1 ? 'subtask' : 'subtasks'; update(); };
      inp.addEventListener('input', () => { const v = parseInt(inp.value, 10); if (!isNaN(v) && v >= min && v <= max) { obj[key] = v; update(); } });
      return h('span', { class: 'lab-step' },
        h('button', { class: 'iconbtn', title: 'Fewer subtasks', onclick: () => set(obj[key] - 1) }, '−'), inp,
        h('button', { class: 'iconbtn', title: 'More subtasks', onclick: () => set(obj[key] + 1) }, '+'));
    }
    function sel(label, obj, key, options) {
      const s = h('select', null, options.map(([v, t]) => h('option', { value: v, selected: obj[key] === v }, t)));
      s.addEventListener('change', () => { obj[key] = s.value; update(); });
      return h('label', { class: 'f' }, label, s);
    }
    function chk(label, obj, key) {
      const i = h('input', { type: 'checkbox', checked: !!obj[key] });
      i.addEventListener('change', () => { obj[key] = i.checked; update(); });
      return h('label', { class: 'row', style: { gap: '6px', fontSize: '13px', flexWrap: 'nowrap', alignItems: 'flex-start' } }, i, label);
    }
    const hasAdvanced = o => (o.part && o.part !== 'auto') || o.group || (o.chain && o.chain !== 'auto');

    function buildEditor() {
      left.innerHTML = '';
      const cl = model.cluster;
      const adv = h('details', { class: 'lab-more', open: advOpen.v || cl.coresPerTm < cl.slotsPerTm || cl.chaining === false || cl.unaligned || cl.maxParallelism > 0 },
        h('summary', null, 'Advanced cluster settings'),
        h('div', { class: 'lab-grid2' },
          num('CPU cores per TM', cl, 'coresPerTm', { min: 1, max: 32 }),
          num('Max parallelism (0 = auto)', cl, 'maxParallelism', { min: 0 })),
        h('div', { style: { display: 'grid', gap: '4px', marginTop: '8px' } },
          chk('Operator chaining enabled', cl, 'chaining'),
          chk('Checkpointing enabled', cl, 'checkpointing'),
          chk('Unaligned checkpoints', cl, 'unaligned')));
      adv.addEventListener('toggle', () => { advOpen.v = adv.open; });
      left.appendChild(h('div', { class: 'card' },
        h('div', { class: 'pd-h' }, '🖥️ Cluster'),
        h('div', { class: 'lab-grid2' },
          num('TaskManagers (machines)', cl, 'tms', { min: 1, max: 8 }),
          num('Slots per TaskManager', cl, 'slotsPerTm', { min: 1, max: 16 }),
          h('div', { style: { gridColumn: '1 / -1' } }, num('Messages/s from Kafka', cl, 'sourceRate', { min: 100, step: 1000 }))),
        adv));

      const list = h('div', { class: 'ops-list' });
      model.ops.forEach((o, i) => {
        const K = FA.Sim.KINDS[o.kind];
        const box = h('div', { class: 'op' + (K.pseudo ? ' pseudo' : '') });
        box.appendChild(h('div', { class: 'oh' },
          h('span', { class: 'lab-on' }, h('span', null, `${i + 1}. ${o.name}`), h('span', { class: 'lab-kind' }, K.pseudo ? 'keyBy: changes the next edge' : K.label)),
          h('span', { class: 'tools' },
            h('button', { class: 'iconbtn', title: 'Move up', onclick: () => { if (i > 0) { [model.ops[i - 1], model.ops[i]] = [model.ops[i], model.ops[i - 1]]; buildEditor(); update(); } } }, '↑'),
            h('button', { class: 'iconbtn', title: 'Move down', onclick: () => { if (i < model.ops.length - 1) { [model.ops[i + 1], model.ops[i]] = [model.ops[i], model.ops[i + 1]]; buildEditor(); update(); } } }, '↓'),
            h('button', { class: 'iconbtn', title: 'Remove', onclick: () => { model.ops.splice(i, 1); buildEditor(); update(); } }, '✕'))));
        if (!K.pseudo) box.appendChild(h('div', { class: 'lab-prow' }, h('span', null, 'Parallelism'), stepper(o, 'p', 1, 64), h('span', { class: 'muted' }, o.p === 1 ? 'subtask' : 'subtasks')));
        if (K.pseudo && (o.skew > 0 || o.preAgg)) box.appendChild(h('div', { style: { marginTop: '6px' } }, chk(`Pre-aggregate (combine before the shuffle). The hot key gets ${Math.round((o.skew || 0) * 100)}% of the traffic.`, o, 'preAgg')));
        const more = h('details', { class: 'lab-more', open: openMore.has(o.id) || hasAdvanced(o) });
        more.addEventListener('toggle', () => { if (more.open) openMore.add(o.id); else openMore.delete(o.id); });
        more.appendChild(h('summary', null, 'More settings'));
        const body = h('div', { class: 'ob' });
        const nameInp = h('input', { value: o.name });
        nameInp.addEventListener('input', () => { o.name = nameInp.value; update(); });
        nameInp.addEventListener('change', buildEditor);
        body.appendChild(h('label', { class: 'f', style: { gridColumn: '1 / -1' } }, 'Name (shown in the graph)', nameInp));
        if (K.pseudo) {
          body.appendChild(num('Hot-key share (0–1)', o, 'skew', { min: 0, max: 1, step: 0.05 }, true));
          body.appendChild(h('div', { class: 'muted', style: { gridColumn: '1 / -1', fontSize: '12px' } }, 'keyBy is not an operator, so it never gets its own box. It turns the NEXT edge into HASH: all messages with the same key go to the same subtask.'));
        } else {
          body.appendChild(num('Cost per message (µs)', o, 'cost', { min: 0, step: 1 }));
          if (o.kind !== 'sink' && o.kind !== 'source') body.appendChild(num('Messages out per message in', o, 'sel', { min: 0, step: 0.1 }));
          if (o.kind !== 'source' && !(model.ops[i - 1] && model.ops[i - 1].kind === 'keyby'))
            body.appendChild(sel('Incoming partitioning', o, 'part', [['auto', 'auto (forward/rebalance)'], ['forward', 'forward()'], ['rebalance', 'rebalance()'], ['rescale', 'rescale()'], ['shuffle', 'shuffle()'], ['broadcast', 'broadcast()'], ['global', 'global()']]));
          const g = h('input', { value: o.group || '', placeholder: '(same as input)' });
          g.addEventListener('input', () => { o.group = g.value.trim(); update(); });
          body.appendChild(h('label', { class: 'f' }, 'Slot sharing group', g));
          body.appendChild(sel('Chaining', o, 'chain', [['auto', 'auto'], ['disable', 'disableChaining()'], ['startNew', 'startNewChain()']]));
        }
        more.appendChild(body);
        box.appendChild(more);
        list.appendChild(box);
      });
      const adder = h('select', null, h('option', { value: '' }, '+ Add an operator…'), Object.entries(FA.Sim.KINDS).map(([k, v]) => h('option', { value: k }, v.label)));
      adder.addEventListener('change', () => {
        if (!adder.value) return;
        const last = model.ops[model.ops.length - 1];
        const newOp = op(adder.value, last ? last.p : 2, adder.value === 'keyby' ? { skew: 0 } : {});
        const sinkIdx = model.ops.findIndex(x => x.kind === 'sink');
        if (sinkIdx >= 0 && adder.value !== 'sink') model.ops.splice(sinkIdx, 0, newOp); else model.ops.push(newOp);
        buildEditor(); update();
      });
      left.appendChild(h('div', { class: 'card' }, h('div', { class: 'pd-h' }, '🔧 Operators', h('span', { class: 'muted', style: { fontWeight: 400, fontSize: '12px' } }, 'in program order')), list, adder));
    }

    /* ---------- dashboard ---------- */
    const goalBox = h('div');
    const story = h('div');
    const statusBar = h('div', { class: 'metrics-grid', style: { marginBottom: '12px' } });
    const graph = h('div', { class: 'graph-wrap' });
    const legend = h('div', { class: 'legend' },
      h('span', null, h('i', { style: { background: 'rgb(61,139,253)' } }), 'Idle: has spare time'),
      h('span', null, h('i', { style: { background: 'rgb(235,64,52)' } }), 'Busy: working flat out'),
      h('span', null, h('i', { style: { background: 'rgb(20,20,20)' } }), 'Backpressured: waiting for the next box'),
      h('span', null, '🔥 slowest box'));
    const tabsEl = h('div', { class: 'tabs' });
    const tabBody = h('div', { class: 'card' });
    const chalList = h('div');
    right.append(goalBox, story, statusBar, h('div', { class: 'lab-graph' }, graph, legend), tabsEl, tabBody, chalList);

    const TABS = [['subtasks', 'Subtasks of a box'], ['chain', 'Why these boxes?'], ['slots', 'Slots'], ['ckpt', 'Checkpoints'], ['code', 'Code']];
    function drawTabs() {
      tabsEl.innerHTML = '';
      TABS.forEach(([k, t]) => tabsEl.appendChild(h('button', { class: tab === k ? 'on' : '', onclick: () => { tab = k; drawTabs(); drawTab(); } }, t)));
    }

    function update() {
      res = FA.Sim.compile(model);
      if (!challenge) { store.state.labSaved = model; store.save(); }
      const ex = explain(res, model, !!challenge);
      if (challenge && ex.sev === 'ok' && challenge.goals.every(([, f]) => f(res, model))) ex.tip = null;
      story.innerHTML = '';
      story.appendChild(h('div', { class: 'lab-story ' + ex.sev },
        h('div', { class: 'lab-kick' }, 'WHAT IS HAPPENING'),
        h('div', { class: 'lab-sh' }, ex.head),
        h('div', null, ex.text),
        ex.tip ? h('div', { class: 'lab-tip' }, h('b', null, '👉 Try: '), ex.tip) : null,
        ex.raw ? h('details', { class: 'lab-more', style: { marginTop: '6px' } }, h('summary', null, 'Show the Flink error'), h('code', { style: { display: 'block', whiteSpace: 'pre-wrap', marginTop: '6px' } }, ex.raw)) : null,
        res.errors.slice(1).map(e => h('div', { class: 'muted', style: { fontSize: '12.5px', marginTop: '4px' } }, '• ' + e))));
      statusBar.innerHTML = '';
      const m = (k, v, extra, cls) => h('div', { class: 'metric' + (cls ? ' ' + cls : '') }, h('div', { class: 'k' }, k), h('div', { class: 'v' }, v), extra ? h('div', { class: 'k' }, extra) : null);
      const pct = res.sourceRate ? Math.round(100 * res.throughput / res.sourceRate) : 0;
      const short = res.slotsRequired > res.slotsAvailable;
      statusBar.append(
        m('Job status', h('span', { class: 'status-badge st-' + (res.status === 'RUNNING' ? 'RUNNING' : res.status === 'FAILED' ? 'FAILED' : 'CREATED') }, res.status)),
        m('Keeps up with Kafka?', pct >= 99 ? 'Yes ✓' : `${pct}%`, `${FA.fmt(res.throughput)} of ${FA.fmt(res.sourceRate)} msg/s`, pct >= 99 ? 'm-ok' : 'm-bad'),
        m('Boxes (tasks)', `${res.vertices.length}`, 'chained operators share a box'),
        m('Slots used', `${res.slotsRequired} / ${res.slotsAvailable}`, short ? 'not enough slots!' : 'fits', short ? 'm-bad' : ''));
      if (selected >= res.vertices.length) selected = -1;
      FA.SimView.renderGraph(graph, res, { selected, onSelect: id => { selected = id; tab = 'subtasks'; drawTabs(); update(); } });
      drawTab();
      drawChallenge();
    }

    function drawTab() {
      tabBody.innerHTML = '';
      if (tab === 'subtasks') {
        const v = res.vertices[selected >= 0 ? selected : (res.bottleneck >= 0 ? res.bottleneck : 0)];
        if (!v) { tabBody.appendChild(h('div', { class: 'muted' }, 'No boxes yet.')); return; }
        tabBody.appendChild(h('div', { class: 'muted', style: { fontSize: '13px', marginBottom: '6px' } }, selected >= 0 ? 'The box you clicked:' : (res.limited && res.bottleneck >= 0 ? 'Showing the slowest box. Click any box in the graph to see another one.' : 'Click any box in the graph to see its subtasks.')));
        tabBody.appendChild(h('div', { style: { marginBottom: '8px' } }, h('b', null, v.name), h('span', { class: 'muted' }, ` · ${v.p} subtask${v.p > 1 ? 's' : ''} · backpressure `),
          h('span', { class: 'pill ' + (v.bpStatus === 'HIGH' ? 'bad' : v.bpStatus === 'LOW' ? 'warn' : 'ok') }, v.bpStatus)));
        const bar = (x, col) => h('div', { class: 'lab-bar' }, h('div', null, h('div', { style: { width: Math.round(x * 100) + '%', background: col } })), h('span', null, Math.round(x * 100) + '%'));
        const tbl = h('table', { class: 't' }, h('tr', null, ['Subtask', 'Messages in/s', 'Busy', 'Backpressured', 'Idle'].map(x => h('th', null, x))));
        v.sub.forEach(s => tbl.appendChild(h('tr', null, h('td', null, `#${s.s + 1}`), h('td', null, FA.fmt(s.recIn)),
          h('td', null, bar(s.busy, '#eb4034')), h('td', null, bar(s.bp, '#8c96a8')), h('td', null, bar(s.idle, '#3d8bfd')))));
        tabBody.appendChild(tbl);
        tabBody.appendChild(h('div', { class: 'muted', style: { fontSize: '12.5px', marginTop: '8px' } },
          'Each row is one parallel copy of the box. Busy + backpressured + idle is about 100%. If one subtask is much busier than the others, the data is skewed (a hot key). The status is OK up to 10% backpressured, LOW up to 50%, and HIGH above that.'));
      } else if (tab === 'chain') {
        tabBody.appendChild(h('div', { class: 'muted', style: { fontSize: '13px', marginBottom: '6px' } }, 'Flink joins neighbouring operators into one box (a chain) when it can. Inside a box, messages are handed over in memory. Between boxes, they are serialized and sent through the network.'));
        const ul = h('ul');
        res.real.forEach((r, i) => {
          if (i === 0) { ul.appendChild(h('li', null, h('b', null, r.name), ' starts the first box.')); return; }
          ul.appendChild(h('li', null, h('b', null, r.name), r.chained ? ` joins the same box as "${res.real[i - 1].name}".` :
            ` starts a new box because ${r.chainBreak.join(', ')}.`));
        });
        tabBody.appendChild(ul);
      } else if (tab === 'slots') FA.SimView.renderSlots(tabBody, res);
      else if (tab === 'ckpt') {
        if (!res.ckpt) { tabBody.appendChild(h('div', null, 'Checkpointing is off (see Advanced cluster settings). After a failure, all state is lost and reading restarts from the offsets committed in Kafka.')); return; }
        tabBody.appendChild(h('div', { class: 'kv' },
          h('span', { class: 'muted' }, 'Mode'), h('span', null, res.cl.unaligned ? 'Exactly-once, unaligned' : 'Exactly-once, aligned barriers'),
          h('span', { class: 'muted' }, 'How long a checkpoint takes'), h('span', null, res.ckpt.durationS.toFixed(1) + ' s' + (res.ckpt.durationS > 60 ? ' ⚠️ slow' : '')),
          h('span', { class: 'muted' }, 'Time waiting for barriers'), h('span', null, res.ckpt.alignmentS.toFixed(1) + ' s'),
          h('span', { class: 'muted' }, 'Checkpoint size'), h('span', null, res.ckpt.sizeNote)));
        tabBody.appendChild(h('div', { class: 'callout', style: { marginTop: '10px' } }, 'Checkpoint barriers travel with the messages. When boxes are backpressured, the buffers are full, so barriers get stuck behind messages and aligned checkpoints become slow. Unaligned checkpoints let barriers skip ahead, but then the in-flight messages must be saved too. (This is a simplified estimate.)'));
      } else if (tab === 'code') {
        tabBody.appendChild(h('div', { class: 'row', style: { marginBottom: '8px' } },
          h('button', { class: 'btn sm' + (codeLang === 'java' ? ' primary' : ''), onclick: () => { codeLang = 'java'; drawTab(); } }, 'Java DataStream'),
          h('button', { class: 'btn sm' + (codeLang === 'beam' ? ' primary' : ''), onclick: () => { codeLang = 'beam'; drawTab(); } }, 'Beam on Flink')));
        if (codeLang === 'java') tabBody.appendChild(h('pre', null, h('code', null, FA.Sim.javaCode(model, res))));
        else {
          tabBody.appendChild(h('div', { class: 'callout beam' }, h('b', null, 'Beam view'), 'Beam on Flink usually runs every transform at the same job parallelism (--parallelism). Per-operator parallelism, slot groups and partitioning calls are Flink DataStream features you do not get directly in Beam. GroupByKey, Combine.perKey and stateful DoFns show up as HASH edges.'));
          tabBody.appendChild(h('pre', null, h('code', null, FA.Sim.beamCode(model))));
        }
      }
    }

    function drawChallenge() {
      goalBox.innerHTML = ''; chalList.innerHTML = '';
      if (!challenge) {
        const card = h('div', { class: 'card' }, h('div', { class: 'pd-h' }, '🎯 Challenges', h('span', { class: 'muted', style: { fontWeight: 400, fontSize: '12px' } }, 'each one is a broken job for you to fix')));
        const grid = h('div', { class: 'lab-chals' });
        FA.labChallenges.forEach(ch => {
          const done = !!store.state.challenges[ch.id];
          grid.appendChild(h('a', { class: 'chal' + (done ? ' done' : ''), href: `#/lab/${ch.id}` },
            h('div', { class: 'row', style: { justifyContent: 'space-between', flexWrap: 'nowrap' } }, h('b', null, (done ? '✅ ' : '') + ch.title), h('span', { class: 'pill' + (done ? ' ok' : '') }, done ? 'solved' : `+${ch.xp} XP`)),
            h('div', { class: 'muted', style: { fontSize: '12.5px', marginTop: '4px' } }, ch.story)));
        });
        card.appendChild(grid);
        chalList.appendChild(card);
        return;
      }
      const results = challenge.goals.map(([t, f]) => [t, !!f(res, model)]);
      const all = results.every(x => x[1]);
      const box = h('div', { class: 'card', style: { borderColor: all ? 'var(--ok)' : 'var(--accent)' } },
        h('b', null, '🎯 Goals'),
        results.map(([t, ok]) => h('div', { class: 'goal ' + (ok ? 'met' : 'unmet') }, (ok ? '✅ ' : '⬜ ') + t)),
        h('details', { style: { marginTop: '8px' } }, h('summary', { class: 'muted' }, 'Hint'), h('div', { style: { marginTop: '6px' } }, challenge.hint)));
      if (all) {
        if (!store.state.challenges[challenge.id]) { store.state.challenges[challenge.id] = true; store.addXp(challenge.xp, 'Challenge solved: ' + challenge.title); }
        box.appendChild(h('div', { style: { marginTop: '10px' } }, h('span', { class: 'pill ok' }, '🏆 Challenge solved!'), ' ', h('a', { class: 'btn sm', href: '#/lab' }, 'Back to the lab')));
      }
      goalBox.appendChild(box);
    }

    buildEditor(); drawTabs(); update();
  };
})(window.FA);
