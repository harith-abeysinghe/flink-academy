/* Animated diagrams for lessons 6, 7 and 10 (ordering, broadcast, state, checkpoints) */
(function (FA) {
  'use strict';
  const D = FA.registerDiagram;
  const C = FA.DG.SOLID;
  const lane = (S, x, y, txt) => S.text(x, y, txt, { anchor: 'start', size: 11, weight: 700, fill: '#93a0bb' });

  /* L6: FIFO per channel */
  D('fifo-channels', {
    title: 'Order is guaranteed per channel, not per key', h: 275,
    build(S) {
      const st = {};
      const u1 = S.box(30, 40, 130, 54, 'Sender u1', { sub: 'map[1]' });
      const u2 = S.box(30, 176, 130, 54, 'Sender u2', { sub: 'map[2]' });
      const r = S.box(560, 108, 170, 54, 'Receiver', { sub: 'window[1] (owns key A)' });
      const c1 = S.arrow(160, 67, 558, 126, { label: 'channel u1 → receiver (FIFO)', ly: -14 });
      const c2 = S.arrow(160, 203, 558, 146, { label: 'channel u2 → receiver (FIFO)', ly: 16 });
      S.text(440, 238, 'arrival order:', { anchor: 'end', size: 12, fill: '#93a0bb' });
      const send = (A, lbl, from, i, tone, ms) => {
        const tk = S.token(from[0], from[1], lbl, { tone });
        return A.path(tk, [[558, 136], [475 + i * 44, 238]], ms).then(() => tk);
      };
      const warn = S.text(640, 238, 'A3 arrived before A2', { tone: 'bad', weight: 700, size: 12.5, anchor: 'start', hidden: true });
      return [
        { cap: 'Two sender subtasks feed one receiver. Each sender→receiver pair is a <b>channel</b>, and every channel is FIFO.' },
        { cap: 'u1 sends A1, then B1. They arrive in the same order, because a channel never reorders.',
          run: async A => { await A.stagger([['A1', 'info'], ['B1', 'warn']], ([l, t], i) => send(A, l, [160, 67], i, t, 1200), 500); } },
        { cap: 'Next, u1 sends A2 and, a moment later, u2 sends A3. They travel on <b>different channels</b>, and u1\'s channel is congested.',
          run: async A => {
            const p2 = send(A, 'A2', [160, 67], 3, 'info', 2600);
            await A.wait(350);
            st.a3 = await send(A, 'A3', [160, 203], 2, 'info', 1000);
            st.a2 = await p2;
          } },
        { cap: 'A3 overtook A2. Per-key order holds only when every record of the key comes from the <b>same</b> sender, for example when Kafka is partitioned by that key.',
          run: async A => { S.stroke(st.a2, C.bad, 3); S.stroke(st.a3, C.bad, 3); c2.p.setAttribute('stroke', C.warn); await A.show(warn); } }
      ];
    }
  });

  /* L6: broadcast state */
  D('broadcast-state', {
    title: 'Broadcast state: every instance keeps its own copy of the rules', h: 325,
    build(S) {
      S.box(20, 30, 140, 54, 'Rules topic', { tone: 'purple', sub: 'tiny, rare updates' });
      S.box(20, 232, 140, 54, 'Orders topic', { tone: 'info', sub: 'huge, constant' });
      const ins = [0, 1, 2].map(i => S.box(400, 30 + i * 101, 220, 70, `process[${i}]`, { sub: 'rules: { }' }));
      const alerts = S.box(680, 131, 105, 70, 'Alerts', { tone: 'muted' });
      ins.forEach((b, i) => {
        S.arrow(160, 57, 398, b.cy - 10, { color: C.purple, dash: '5 4', label: i === 0 ? 'BROADCAST' : null, lcolor: C.purple, ly: -12 });
        S.arrow(160, 259, 398, b.cy + 12, { color: '#3d6fbf', label: i === 2 ? 'HASH (keyBy customer)' : null, lcolor: C.info, ly: 14 });
        S.arrow(620, b.cy, 678, alerts.cy, { color: '#3a4766' });
      });
      return [
        { cap: 'A tiny rules stream and a big orders stream meet in a (Keyed)BroadcastProcessFunction with 3 parallel instances.' },
        { cap: 'A new rule arrives. The BROADCAST edge sends a copy to <b>every</b> instance, and each one stores it in its broadcast state.',
          run: async A => { await A.all(ins.map(b => A.fly('R1', [160, 57], [398, b.cy - 10], { tone: 'purple', ms: 1000 }))); ins.forEach(b => { S.sub(b, 'rules: { R1: amount > 1000 }'); S.tone(b, 'purple'); }); await A.wait(300); ins.forEach(b => S.tone(b, 'box')); } },
        { cap: 'Orders are keyed as usual: each order goes to <b>one</b> instance, which checks it against its read-only copy of the rules.',
          run: async A => {
            const orders = [['$50', 0], ['$4200', 1], ['$90', 2]];
            await A.stagger(orders, async ([l, i]) => {
              await A.fly(l, [160, 259], [398, ins[i].cy + 12], { tone: 'info', ms: 900 });
              if (i === 1) { S.tone(ins[1], 'warn'); await A.fly('alert', [620, ins[1].cy], [678, alerts.cy], { tone: 'bad', ms: 600 }); S.tone(alerts, 'bad'); }
            }, 400);
          } },
        { cap: 'Instances cannot talk to each other, so only the broadcast side may change broadcast state, and every instance must apply the same updates. Each instance also checkpoints its own copy: keep it small.',
          run: async A => { ins.forEach(b => { S.tone(b, 'purple'); S.sub(b, 'rules: { R1 } · own copy checkpointed'); }); await A.wait(300); } }
      ];
    }
  });

  /* L7: keyed state + operator state */
  D('keyed-state', {
    title: 'Keyed state lives with its key; operator state lives with the instance', h: 292,
    build(S) {
      const src = S.box(20, 105, 140, 70, 'Kafka source', { sub: 'offset p0 = 41' });
      S.text(90, 196, 'operator state\n(per instance)', { size: 11, fill: '#93a0bb' });
      const sub = [S.box(330, 18, 230, 124, 'window[0]', { corner: true }), S.box(330, 156, 230, 124, 'window[1]', { corner: true })];
      S.text(655, 150, 'keyed state\n(per key)', { size: 11, fill: '#93a0bb' });
      S.arrow(160, 140, 328, 80, { label: 'HASH', ly: -10 }); S.arrow(160, 140, 328, 218);
      const owner = { A: 0, C: 0, E: 0, G: 0, B: 1, D: 1, F: 1 };
      const row = {}, cnt = {}, used = [0, 0];
      for (const k of 'ACEGBDF') {
        const s = owner[k];
        row[k] = S.text(350, sub[s].by + 42 + used[s]++ * 22, '', { anchor: 'start', size: 12.5, mono: true, hidden: true, fill: '#e6ebf5' });
        cnt[k] = 0;
      }
      let off = 41;
      const rec = async (A, k, ms) => {
        const s = sub[owner[k]];
        await A.fly(k, [160, 140], [s.L + 200, s.cy + 8], { tone: k === 'A' ? 'warn' : 'info', ms: ms || 800 });
        cnt[k]++; off++;
        A.text(row[k], `${k} → count ${cnt[k]}`); await A.show(row[k]);
        S.sub(src, 'offset p0 = ' + off);
      };
      return [
        { cap: 'After <code>keyBy</code>, each key lives on exactly one subtask, and so does that key\'s state.' },
        { cap: 'Each record updates the state of <b>its own key</b>. Flink sets the current key before calling your function, so <code>state.value()</code> returns that key\'s value.',
          run: async A => { for (const k of 'ABACBA') await rec(A, k, 700); } },
        { cap: 'The source has state too, but it belongs to the parallel instance, not to a key: <b>operator state</b> such as Kafka offsets per partition.',
          run: async A => { S.tone(src, 'purple'); await A.blink(src.s, 2); } },
        { cap: 'Keys keep coming (new customers, new order IDs). Without State TTL or timers that call <code>clear()</code>, keyed state grows forever.',
          run: async A => { S.tone(src, 'box'); await A.stagger([...'DEFG'], k => rec(A, k, 500), 220); sub.forEach(s => S.tone(s, 'warn')); } }
      ];
    }
  });

  /* L7: one state field, a different value per key (Flink sets the current key) */
  D('current-key', {
    title: 'One state field, one value per key: Flink picks the row', h: 300,
    build(S) {
      lane(S, 20, 20, 'INCOMING RECORDS');
      S.arrow(20, 80, 188, 80);
      S.box(190, 30, 340, 104, 'Your Dedup function (one object for all keys)', { corner: true });
      const code = [
        S.text(206, 64, 'if (seen.value() == null) {', { anchor: 'start', mono: true, size: 12 }),
        S.text(206, 86, '  seen.update(true); out.collect(e);', { anchor: 'start', mono: true, size: 12 }),
        S.text(206, 108, '} // else: drop the duplicate', { anchor: 'start', mono: true, size: 12 })
      ];
      const hi = (t, on) => t.setAttribute('fill', on ? C.warn : '#e6ebf5');
      const ck = S.text(360, 151, 'current key: (none)', { tone: 'purple', weight: 700, size: 12.5 });
      S.box(190, 166, 340, 124, 'Keyed state "seen" (Flink keeps one row per key)', { corner: true, tone: 'muted' });
      const ROW = { A: 206, B: 234, C: 262 };
      const hl = S.rect(206, ROW.A - 12, 308, 24, { tone: 'purple', rx: 6, hidden: true });
      const row = {
        A: S.text(226, ROW.A, 'key A → true', { anchor: 'start', mono: true, size: 12.5 }),
        B: S.text(226, ROW.B, 'key B → (empty)', { anchor: 'start', mono: true, size: 12.5 }),
        C: S.text(226, ROW.C, 'key C → (empty)', { anchor: 'start', mono: true, size: 12.5 })
      };
      const outB = S.box(610, 40, 170, 56, 'forwarded', { tone: 'ok', sub: 'out.collect(e)' });
      const dropB = S.box(610, 200, 170, 56, 'dropped', { tone: 'bad', sub: 'duplicate' });
      S.arrow(530, 70, 608, 68); S.arrow(530, 110, 608, 222);
      let tk;
      const arrive = (A, k) => A.fly(k, [30, 80], [168, 80], { tone: 'warn', keep: true, ms: 800 });
      const leave = async (A, box) => { await A.move(tk, box.cx, box.cy, 700); await A.hide(tk); S.remove(tk); await A.blink(box, 1); };
      return [
        { cap: 'One subtask handles <b>many keys</b>, but your function has only <b>one</b> <code>seen</code> field. Behind that field, Flink keeps a table with a separate value for every key.' },
        { cap: 'A record with key <b>B</b> arrives. Before it calls <code>processElement</code>, Flink sets the <b>current key</b> to B, so every state call now points at row B.',
          run: async A => { tk = await arrive(A, 'B'); A.text(ck, 'current key: B'); hl.setAttribute('y', ROW.B - 12); await A.show(hl); } },
        { cap: '<code>seen.value()</code> reads row B: it is empty (null), so this is the first B. <code>seen.update(true)</code> writes to <b>row B only</b>, and the record is forwarded.',
          run: async A => {
            hi(code[0], 1); await A.fly('null', [470, ROW.B], [470, 64], { tone: 'muted', ms: 700 });
            hi(code[0], 0); hi(code[1], 1);
            await A.fly('true', [470, 86], [470, ROW.B], { tone: 'ok', ms: 700 });
            A.text(row.B, 'key B → true'); row.B.setAttribute('fill', C.ok);
            await leave(A, outB); hi(code[1], 0);
          } },
        { cap: 'Next comes a record with key <b>A</b>. Flink switches the current key to A, so the <b>same line of code</b> now reads row A.',
          run: async A => { tk = await arrive(A, 'A'); A.text(ck, 'current key: A'); await A.to(hl, { y: ROW.A - 12 }, 450); } },
        { cap: '<code>seen.value()</code> returns <b>true</b> for A, because an earlier A already set it. The record is a duplicate and is dropped. Rows B and C were not touched.',
          run: async A => {
            hi(code[0], 1); await A.fly('true', [470, ROW.A], [470, 64], { tone: 'ok', ms: 700 });
            hi(code[0], 0); hi(code[2], 1); await leave(A, dropB);
          } },
        { cap: 'Takeaway: you never pass the key yourself, and you cannot read another key\'s state from here. State calls always go to the key of the record (or timer) being processed.' }
      ];
    }
  });

  /* L7: the five keyed state types fed the same events */
  D('keyed-state-types', {
    title: 'Five keyed state types, fed the same three events', h: 350,
    build(S) {
      S.text(20, 28, 'events for key "user-7":', { anchor: 'start', size: 12, fill: '#93a0bb', weight: 600 });
      const EV = ['tea 5', 'cake 3', 'tea 4'];
      const chips = EV.map((e, i) => S.token(232 + i * 72, 28, e, { tone: 'muted' }));
      const TYPES = [
        ['ValueState<Integer>', 'update(price)', 'last write wins', ['5', '3', '4']],
        ['ListState<Order>', 'add(order)', 'grows until cleared', ['[tea 5]', '[tea 5, cake 3]', '[tea 5, cake 3, tea 4]']],
        ['MapState<String, Integer>', 'put(item, price)', 'get/put one entry', ['{tea=5}', '{tea=5, cake=3}', '{tea=4, cake=3}']],
        ['ReducingState<Integer>', 'add(price), reduce = sum', 'merged on every add', ['5', '8', '12']],
        ['AggregatingState<Integer, Double>', 'add(price), aggregate = avg', 'accumulator ≠ result', ['acc{sum 5, n 1} → 5.0', 'acc{sum 8, n 2} → 4.0', 'acc{sum 12, n 3} → 4.0']]
      ];
      const rows = TYPES.map((t, i) => {
        const y = 52 + i * 54;
        S.box(20, y, 258, 44, t[0], { sub: t[1], size: 12.5, subMono: true });
        const r = S.box(290, y, 292, 44, '(empty)', { tone: 'muted', mono: true, size: 12, weight: 500 });
        S.text(596, y + 22, t[2], { anchor: 'start', size: 11.5, fill: '#93a0bb' });
        return r;
      });
      const note = S.text(400, 336, 'Every row is per key: a record for "user-8" starts again from (empty) in all five.', { tone: 'ok', weight: 700, size: 12.5, hidden: true });
      const feed = async (A, i) => {
        S.tone(chips[i], 'warn');
        await A.stagger(rows, (r, j) => A.fly('', [chips[i]._tx, 40], [r.bx + 18, r.cy], { r: 6, tone: 'warn', ms: 650 })
          .then(() => { S.tone(r, 'info'); S.label(r, TYPES[j][3][i]); }), 90);
        S.tone(chips[i], 'ok');
      };
      return [
        { cap: 'Each type is a different <b>shape</b> of per-key memory. Watch what each one holds after the same three events for key user-7 (an item and a price).' },
        { cap: 'Event <code>tea 5</code>: every type now holds something for user-7.', run: A => feed(A, 0) },
        { cap: 'Event <code>cake 3</code>: ValueState is overwritten, ListState appends, MapState adds a <code>cake</code> entry, ReducingState sums to 8, and AggregatingState updates its (sum, count) accumulator.', run: A => feed(A, 1) },
        { cap: 'Event <code>tea 4</code>: ValueState keeps only the last price, and MapState <b>overwrites</b> its <code>tea</code> entry. The others keep accumulating.',
          run: async A => { await feed(A, 2); S.tone(rows[0], 'warn'); S.tone(rows[2], 'warn'); } },
        { cap: 'All five are scoped to the <b>current key</b>. Reducing and Aggregating state keep only the running result, not the events, so they stay small. ListState keeps every event, so clear it or use TTL.',
          run: async A => { S.tone(rows[0], 'info'); S.tone(rows[2], 'info'); await A.show(note); } }
      ];
    }
  });

  /* L7: operator state redistribution on rescale */
  D('operator-state-rescale', {
    title: 'Operator state on rescale: even-split vs union', h: 300,
    build(S) {
      lane(S, 30, 16, 'BEFORE: PARALLELISM 2 (each source instance keeps its own list of partition offsets)');
      const old = [S.box(30, 26, 360, 70, 'source[0]', { corner: true }), S.box(410, 26, 360, 70, 'source[1]', { corner: true })];
      const P = [['p0', 41], ['p1', 17], ['p2', 90], ['p3', 5], ['p4', 63], ['p5', 28]];
      const chips = P.map(([p, o], i) => S.token(old[i < 3 ? 0 : 1].bx + 80 + (i % 3) * 105, 68, `${p} @${o}`, { tone: 'purple' }));
      const l2 = lane(S, 30, 134, 'AFTER: PARALLELISM 3, restored from a savepoint'); l2.setAttribute('opacity', 0);
      const nw = [0, 1, 2].map(j => S.box(30 + j * 252, 144, 236, 76, 'source[' + j + ']', { corner: true, hidden: true }));
      const mode = S.text(400, 246, '', { weight: 700, size: 13.5, tone: 'warn' });
      const note = S.text(400, 270, '', { size: 12, fill: '#93a0bb' });
      return [
        { cap: 'Two source instances. Each keeps <b>its own list</b> of (partition, offset) pairs, e.g. p0 has been read up to offset 41. No key is involved: this is <b>operator state</b>, owned by the parallel instance.' },
        { cap: 'Rescale to 3 with <b>even-split</b> (the default, <code>getListState</code>): Flink joins all the lists and deals them out in equal pieces, so each new instance gets 2 partitions.',
          run: async A => {
            await A.show(l2, ...nw);
            A.text(mode, 'EVEN-SPLIT'); A.text(note, 'all lists are joined, then cut into equal pieces: 2 entries per instance');
            chips.forEach(c => c.parentNode.appendChild(c));
            await A.all(chips.map((c, i) => A.wait(i * 100).then(() => A.move(c, nw[i >> 1].bx + 62 + (i % 2) * 112, 190, 900))));
            await A.all(old.map(o => A.fade(o, 0.35)));
          } },
        { cap: 'With <b>union</b> (<code>getUnionListState</code>), every new instance receives <b>the whole list</b> and then keeps only the entries it is responsible for. It is used when an instance must see everything to decide, as the legacy Kafka consumer did.',
          run: async A => {
            await A.hide(...chips);
            A.text(mode, 'UNION'); A.text(note, 'every instance receives the full list, then keeps only what it needs');
            const small = [];
            nw.forEach((b, j) => P.forEach(([p], i) => small.push({ j, i, t: S.token(b.bx + 30 + i * 35, 190, p, { tone: 'purple', hidden: true }) })));
            await A.stagger(nw, (b, j) => A.show(small.filter(s => s.j === j).map(s => s.t)), 250);
            await A.wait(400);
            await A.all(small.filter(s => s.i % 3 !== s.j).map(s => A.fade(s.t, 0.18)));
          } },
        { cap: 'Compare with keyed state: there, whole <b>key groups</b> move and each key stays with its own state. Operator state has no keys, so on rescale Flink can only <b>split</b> the lists or <b>copy</b> them to everyone.' }
      ];
    }
  });

  /* L7: HashMap vs RocksDB backend */
  D('state-backends', {
    title: 'Where state lives: HashMap vs RocksDB', h: 330,
    build(S) {
      S.box(20, 16, 370, 196, 'HashMapStateBackend', { corner: true });
      S.box(410, 16, 370, 196, 'EmbeddedRocksDBStateBackend', { corner: true });
      const fnL = S.box(36, 42, 338, 42, 'your function', { sub: 'state.value()', subMono: true });
      const fnR = S.box(426, 42, 338, 42, 'your function', { sub: 'state.value()', subMono: true });
      const heap = S.box(36, 98, 338, 100, 'TaskManager JVM heap: live Java objects', { corner: true, tone: 'info' });
      S.box(426, 98, 150, 100, 'managed memory', { corner: true, tone: 'purple' });
      S.text(501, 150, 'block cache\n+ write buffers', { size: 11, fill: '#93a0bb' });
      const disk = S.box(586, 98, 178, 100, 'local disk (SST files)', { corner: true, tone: 'purple' });
      const OBJ = ['A=3', 'B=1', 'C=7', 'D=2'], SST = ['sst-1', 'sst-2', 'sst-3'];
      const objs = OBJ.map((o, i) => S.token(90 + i * 62, 145, o, { tone: 'info', hidden: i === 3 }));
      const ssts = SST.map((o, i) => S.token(630 + i * 52, 145, o, { tone: 'purple', hidden: i === 2 }));
      const heapSt = S.text(205, 182, '', { size: 11.5, fill: '#93a0bb' });
      const diskSt = S.text(675, 182, '', { size: 11, fill: '#93a0bb' });
      S.box(20, 232, 760, 88, 'checkpoint storage (S3 / HDFS / GCS)', { corner: true, tone: 'muted' });
      const ck = [[205, 266], [205, 292], [595, 266], [595, 292]].map(([x, y]) => S.text(x, y, '', { size: 12, mono: true, fill: '#e6ebf5' }));
      const up = (A, list, labels, tone, to) => A.stagger(list, (c, i) => A.fly(labels[i], [c._tx, c._ty], to, { tone, ms: 800 }), 150);
      return [
        { cap: 'Both backends keep the <b>working copy</b> of keyed state on the TaskManager. The difference is the <b>form</b>: live Java objects on the heap, or serialized bytes in RocksDB.' },
        { cap: 'Reading <code>state.value()</code>: HashMap hands back the object directly. RocksDB finds the <b>bytes</b> (in its cache, or on disk) and <b>deserializes</b> them on every access, which is slower.',
          run: async A => {
            await A.all(
              A.fly('A=3', [90, 145], [205, 63], { tone: 'info', ms: 500 }).then(() => S.sub(fnL, 'got A=3: object reference, no copy')),
              (async () => {
                await A.fly('A', [630, 145], [501, 150], { shape: 'sq', tone: 'purple', ms: 700 });
                await A.fly('A', [501, 150], [595, 63], { shape: 'sq', tone: 'purple', ms: 600 });
                S.sub(fnR, 'bytes → deserialize → A=3');
              })());
          } },
        { cap: 'Checkpoint 1: HashMap writes a <b>full snapshot</b> of all its state. RocksDB uploads its SST files.',
          run: async A => {
            await A.all(
              up(A, objs.slice(0, 3), OBJ, 'info', [205, 266]).then(() => A.text(ck[0], 'chk-1: full copy (3 entries)')),
              up(A, ssts.slice(0, 2), SST, 'purple', [595, 266]).then(() => A.text(ck[2], 'chk-1: sst-1, sst-2')));
          } },
        { cap: 'New data arrives (D=2, a new sst-3). Checkpoint 2: HashMap copies <b>everything again</b>. RocksDB uploads <b>only the new file</b> and reuses sst-1 and sst-2: an <b>incremental</b> checkpoint.',
          run: async A => {
            await A.all(A.show(objs[3]), A.show(ssts[2]));
            await A.all(
              up(A, objs, OBJ, 'info', [205, 292]).then(() => A.text(ck[1], 'chk-2: full copy again (4)')),
              up(A, [ssts[2]], ['sst-3'], 'purple', [595, 292]).then(() => A.text(ck[3], 'chk-2: only sst-3 (incremental)')));
          } },
        { cap: 'As state grows, HashMap hits the heap limit: long GC pauses, then OutOfMemoryError. RocksDB keeps hot data in managed memory and the rest on disk, so state can be far larger than RAM. Small state and lowest latency → HashMap. Large state → RocksDB.',
          run: async A => {
            S.tone(heap, 'bad'); A.text(heapSt, 'state > heap: long GC pauses, then OutOfMemoryError'); heapSt.setAttribute('fill', '#ffd6d6');
            S.tone(disk, 'ok'); A.text(diskSt, 'disk holds far more than RAM'); diskSt.setAttribute('fill', '#d2f5e4');
            await A.all(A.blink(heap, 2), A.blink(disk, 2));
          } }
      ];
    }
  });

  /* L7 + L14: key groups and rescaling */
  D('keygroup-rescale', {
    title: 'Key groups: the unit that moves when you rescale', h: 272,
    build(S) {
      lane(S, 30, 20, 'PARALLELISM 2 (max parallelism = 8 key groups)');
      const old = [S.box(30, 30, 360, 76, 'subtask 0', { corner: true }), S.box(410, 30, 360, 76, 'subtask 1', { corner: true })];
      const kg = [...Array(8)].map((_, i) => S.box(old[i < 4 ? 0 : 1].bx + 14 + (i % 4) * 86, 58, 74, 34, 'kg ' + i, { tone: i < 4 ? 'info' : 'purple', size: 12 }));
      const hashT = S.text(400, 128, 'murmurHash("customer-42") % 8 = 5', { mono: true, size: 12, tone: 'warn', hidden: true });
      const l2 = lane(S, 30, 152, 'PARALLELISM 4 (restored from a savepoint)'); l2.setAttribute('opacity', 0);
      const nw = [0, 1, 2, 3].map(j => S.box(30 + j * 190, 162, 172, 76, 'subtask ' + j, { corner: true, hidden: true }));
      const rule = S.text(400, 258, 'parallelism ≤ max parallelism: a key group is never split', { tone: 'ok', weight: 700, size: 12.5, hidden: true });
      return [
        { cap: 'Keys are hashed into a fixed number of <b>key groups</b> (= max parallelism, here 8). Each subtask owns a contiguous range of them.' },
        { cap: 'A key always maps to the same key group. "customer-42" lands in key group 5, which subtask 1 owns, so its state lives there.',
          run: async A => { await A.show(hashT); await A.fly('customer-42', [400, 128], [kg[5].cx, kg[5].cy], { tone: 'warn', ms: 900 }); S.tone(kg[5], 'warn'); await A.wait(300); S.tone(kg[5], 'purple'); } },
        { cap: 'Rescale to parallelism 4 from a savepoint: <b>whole key groups</b> move to their new owners. No key is re-hashed, and its state travels with its key group.',
          run: async A => {
            await A.hide(hashT); await A.show(l2, ...nw);
            kg.forEach(k => k.parentNode.appendChild(k));
            await A.all(kg.map((k, i) => A.wait(i * 90).then(() => A.move(k, nw[i >> 1].bx + 12 + (i % 2) * 80, 190, 900))));
            await A.fade(old[0], 0.35); await A.fade(old[1], 0.35);
          } },
        { cap: 'With 8 key groups you can run at most 8 subtasks, because there is no smaller unit to hand out. Set max parallelism once, before the first production deployment.', run: A => A.show(rule) }
      ];
    }
  });

  /* L10: a checkpoint end to end */
  D('checkpoint-flow', {
    title: 'Checkpoint 7, from trigger to COMPLETED', h: 330,
    build(S) {
      const st = {};
      const co = S.box(270, 15, 260, 56, 'Checkpoint coordinator', { sub: 'inside the JobMaster' });
      const src = S.box(30, 140, 160, 64, 'Source', { sub: 'Kafka offset 1042' });
      const win = S.box(320, 140, 160, 64, 'Window', { sub: 'state: 12 keys' });
      const snk = S.box(610, 140, 160, 64, 'Sink', { sub: 'open Kafka txn' });
      S.arrow(190, 172, 318, 172); S.arrow(480, 172, 608, 172);
      const store = S.box(200, 262, 400, 58, 'Checkpoint storage (S3 / HDFS)', { corner: true, tone: 'muted' });
      const ent = ['source: offset 1042', 'window: state', 'sink: txn id'].map((t, i) => S.text(222 + i * 128, 299, t, { anchor: 'start', size: 11.5, tone: 'purple', hidden: true }));
      [[110, 204, 270, 260], [400, 204, 400, 260], [690, 204, 530, 260]].forEach(([a, b, c, d]) => S.line(a, b, c, d, { color: '#2a3550', dash: '3 4' }));
      const flow = (A, n) => A.stagger([...Array(n)], () => A.fly('', [190, 172], [608, 172], { r: 7, tone: 'warn', ms: 1500, ease: p => p }), 380);
      const snap = (A, task, i) => A.fly('', [task.cx, task.B], [task === win ? 400 : task === src ? 270 : 530, 262], { shape: 'sq', tone: 'purple', ms: 700 }).then(() => A.show(ent[i]));
      return [
        { cap: 'A running job: records flow from the source, through the window, to the sink.', run: A => flow(A, 3) },
        { cap: 'The coordinator triggers checkpoint 7. The source saves its Kafka offset and injects <b>barrier 7</b> into its output stream.',
          run: async A => {
            await A.fly('trigger 7', [co.cx, co.B], [src.cx, src.T], { tone: 'purple', ms: 800 });
            S.tone(src, 'purple'); await snap(A, src, 0);
            st.recs = [260, 296].map(x => S.token(x, 172, '', { r: 7, tone: 'warn' }));
            st.bar = S.token(214, 172, '7', { shape: 'bar', tone: 'purple', h: 34 });
            await A.blink(st.bar, 1);
          } },
        { cap: 'The barrier flows <b>with</b> the records and never overtakes them. When it reaches the window, the window snapshots its state (asynchronously) and passes the barrier on.',
          run: async A => {
            S.tone(src, 'box');
            await A.all(st.recs.map(r => A.move(r, 400, 172, 700).then(() => A.hide(r))), A.wait(150).then(() => A.move(st.bar, 318, 172, 800)));
            S.tone(win, 'purple'); await snap(A, win, 1);
            await A.move(st.bar, 496, 172, 500);
          } },
        { cap: 'The sink snapshots too (its pending Kafka transaction). Every task <b>acknowledges</b> to the coordinator.',
          run: async A => {
            S.tone(win, 'box');
            await A.move(st.bar, 606, 172, 700); await A.hide(st.bar);
            S.tone(snk, 'purple'); await snap(A, snk, 2);
            await A.all([src, win, snk].map((t, i) => A.fly('ack', [t.cx, t.T], [co.L + 60 + i * 70, co.B], { tone: 'ok', ms: 800 })));
          } },
        { cap: 'All acks are in: checkpoint 7 is <b>COMPLETED</b>. Transactional sinks commit now, and after a failure the job restarts from exactly this point.',
          run: async A => { S.tone(snk, 'box'); S.tone(co, 'ok'); S.label(co, 'Checkpoint 7 COMPLETED'); S.tone(store, 'ok'); S.sub(snk, 'txn committed'); await A.wait(300); } }
      ];
    }
  });

  /* L10: a barrier is a position in each stream, not a time range */
  D('barrier-cut', {
    title: 'Barrier 7 marks a position in each stream, not a time range', h: 340,
    build(S) {
      const st = {};
      const co = S.box(20, 10, 320, 52, 'Checkpoint coordinator', { sub: 'triggers every 60 s (JobManager wall clock)' });
      const Y = [128, 238], IN = [172, 228];
      lane(S, 20, 86, 'KAFKA PARTITION 0');
      lane(S, 20, 196, 'KAFKA PARTITION 1');
      const src = Y.map((y, p) => S.box(20, y - 28, 100, 56, `source[${p}]`, { sub: 'reading' }));
      const win = S.box(610, 140, 170, 120, 'Window', { sub: 'state: 0 records' });
      Y.forEach((y, p) => S.arrow(120, y, 608, IN[p], { via: [[562, y]] }));
      const xs = i => 150 + i * 52;
      const times = [['10:04', '09:58', '10:06', '10:03', '10:02', '10:01', '10:05', '10:00'], ['10:07', '10:02', '09:59', '10:06', '10:01', '10:04', '10:00', '10:03']];
      const cut = [5, 3];            // records with index >= cut[p] were read before the barrier
      const offs = [1042, 877];
      const rec = times.map((row, p) => row.map((t, i) => S.token(xs(i), Y[p], t, { tone: i >= cut[p] ? 'info' : 'muted', size: 10.5, w: 46, hidden: i < cut[p] })));
      const bar = Y.map(y => S.token(134, y, '7', { shape: 'bar', tone: 'purple', h: 36, hidden: true }));
      const legA = S.text(150, 292, '■ read before barrier 7: their effect is in checkpoint 7', { anchor: 'start', size: 12, fill: C.info, hidden: true });
      const legB = S.text(150, 312, '■ read after barrier 7: replayed from Kafka after a restore', { anchor: 'start', size: 12, fill: '#8b97b3', hidden: true });
      const note = S.text(370, 36, 'no time range: 09:58 is behind barrier 7, 10:05 ahead of it', { anchor: 'start', size: 12, tone: 'warn', weight: 700, hidden: true });
      const fin = S.text(400, 330, 'checkpoint 7 = partition 0 @ 1042 + partition 1 @ 877 + window state', { size: 12.5, tone: 'ok', weight: 700, hidden: true });
      let n = 0;
      const drain = (A, p, gap) => A.stagger(rec[p].slice(cut[p]).reverse(), r => A.path(r, [[562, Y[p]], [608, IN[p]]], 520).then(() => { A.hide(r); n++; S.sub(win, `state: ${n} records`); }), gap);
      return [
        { cap: 'Two source subtasks read two Kafka partitions and feed one window. Each chip is a record labelled with its <b>event time</b>. The coordinator starts checkpoints on a <b>wall-clock timer</b> (<code>execution.checkpointing.interval</code>, here 60 s).' },
        { cap: 'The timer fires and the coordinator triggers checkpoint 7. Each source saves its <b>current offset</b> and puts barrier 7 into its output right there. The barrier carries the checkpoint number, not a start or end time.',
          run: async A => {
            await A.all(src.map(s => A.fly('trigger 7', [co.cx, co.B], [s.R - 18, s.T], { tone: 'purple', ms: 800 })));
            src.forEach((s, p) => { S.tone(s, 'purple'); S.sub(s, 'saved: offset ' + offs[p]); });
            await A.show(bar);
          } },
        { cap: 'The stream keeps flowing. Records read <b>after</b> the barrier queue up behind it; the ones read before are ahead of it. That position is all barrier 7 means.',
          run: async A => {
            src.forEach(s => S.tone(s, 'box'));
            await A.all(Y.map((y, p) => A.all(
              A.move(bar[p], (xs(cut[p] - 1) + xs(cut[p])) / 2, y, 800),
              A.stagger(rec[p].slice(0, cut[p]).reverse(), async r => { const x = r._tx; await A.move(r, 134, y, 0); await A.show(r); await A.move(r, x, y, 900); }, 260))));
            src.forEach((s, p) => S.sub(s, 'offset ' + (offs[p] + cut[p])));
            await A.show(legA, legB);
          } },
        { cap: 'Event time plays no part. 09:58 is <b>behind</b> the barrier and 10:05 is <b>ahead</b> of it. Barrier 7 cuts each stream by position (offset), not by event time or processing time. Open windows and timers are simply part of the state it snapshots.',
          run: async A => { const a = rec[0][1], b = rec[0][6]; S.tone(a, 'warn'); S.tone(b, 'warn'); await A.show(note); await A.all(A.blink(a, 2), A.blink(b, 2)); } },
        { cap: 'The window processes the records ahead of the barriers. Barrier 7 from partition 1 arrives first, so the window holds that input back and waits for barrier 7 on partition 0 (<b>alignment</b>).',
          run: async A => {
            await A.all(drain(A, 1, 200), drain(A, 0, 420));
            await A.path(bar[1], [[562, Y[1]], [604, IN[1]]], 700);
            S.sub(win, `${n} records · waiting for partition 0`);
          } },
        { cap: 'Barrier 7 arrives on the other input. The window snapshots its state and forwards the barrier. On a restore, Flink loads this state and rewinds the sources to offsets 1042 and 877, so the grey records are read again: each one still counts exactly once.',
          run: async A => {
            await A.path(bar[0], [[562, Y[0]], [604, IN[0]]], 700);
            S.tone(win, 'purple'); S.sub(win, `snapshot 7: ${n} records`);
            await A.hide(legA, legB); await A.show(fin);
          } }
      ];
    }
  });

  /* L10: why barriers must be aligned (or the overtaken records saved) */
  D('why-alignment', {
    title: 'Barrier 7 arrives on input A first: four ways to react', h: 330,
    build(S) {
      const yA = 100, yB = 200;
      const mode = S.text(20, 22, '', { anchor: 'start', size: 13.5, weight: 700, tone: 'purple' });
      lane(S, 20, 62, 'INPUT A (channel from map[0])');
      lane(S, 20, 162, 'INPUT B (channel from map[1])');
      const qA = S.rect(40, 78, 400, 44, { tone: 'muted' }), qB = S.rect(40, 178, 400, 44, { tone: 'muted' });
      const op = S.box(484, 108, 140, 84, 'Sum', { sub: 'state: { }' });
      S.arrow(440, yA, 482, 132); S.arrow(440, yB, 482, 168);
      const snap = S.box(652, 100, 140, 100, 'Snapshot 7', { sub: '(not taken)', tone: 'muted' });
      const blocked = S.text(436, 64, 'input A blocked', { anchor: 'end', size: 11.5, weight: 700, tone: 'bad', hidden: true });
      const verdict = S.text(400, 286, '', { size: 12.5, weight: 700 });
      const start = { a1: [410, yA], a2: [330, yA], b1: [410, yB], b2: [365, yB], b3: [280, yB] };
      const tk = {};
      Object.entries(start).forEach(([k, p]) => { tk[k] = S.token(p[0], p[1], k, { tone: k[0] === 'a' ? 'info' : 'warn' }); });
      const barA = S.token(370, yA, '7', { shape: 'bar', tone: 'purple', h: 32 });
      const barB = S.token(320, yB, '7', { shape: 'bar', tone: 'purple', h: 32 });
      let state = [];
      const reset = async (A, title) => {
        A.text(mode, title); A.text(verdict, ''); S.tone(verdict, 'box');
        state = []; S.sub(op, 'state: { }'); S.tone(op, 'box');
        S.label(snap, 'Snapshot 7'); S.sub(snap, '(not taken)'); S.tone(snap, 'muted');
        S.tone(qA, 'muted'); await A.hide(blocked);
        await A.all(Object.entries(start).map(([k, p]) => A.move(tk[k], p[0], p[1], 0).then(() => A.show(tk[k]))),
          A.move(barA, 370, yA, 0), A.move(barB, 320, yB, 0), A.show(barA, barB));
      };
      const proc = async (A, k) => {
        const y = k[0] === 'a' ? yA : yB;
        await A.path(tk[k], [[440, y], [op.L + 14, k[0] === 'a' ? 132 : 168]], 650);
        await A.hide(tk[k]); state.push(k); S.sub(op, 'state: ' + state.join(' '));
      };
      const arrive = (A, bar, y) => A.move(bar, 446, y, 600);
      const take = (txt, tone) => { S.tone(snap, tone || 'purple'); S.sub(snap, txt); };
      const say = (txt, tone) => { S.setText(verdict, txt); S.tone(verdict, tone); };
      return [
        { cap: 'A Sum operator after a keyBy reads one channel per upstream subtask, here A and B. Barrier 7 sits <b>behind a1</b> on A and <b>behind b1 and b2</b> on B, so it reaches the operator on A first. A correct snapshot 7 must contain exactly <b>a1, b1 and b2</b>.',
          run: A => reset(A, 'The setup') },
        { cap: '<b>Option 1, snapshot at the first barrier</b> (no Flink mode does this). b2 is not in the snapshot, yet source B saved an offset <i>after</i> b2. After a restore, B resumes behind b2: <b>b2 is lost</b>.',
          run: async A => {
            await reset(A, 'Option 1: snapshot as soon as the first barrier arrives');
            await A.all(proc(A, 'a1'), proc(A, 'b1')); await arrive(A, barA, yA);
            take('a1, b1');
            await A.all(proc(A, 'b2'), proc(A, 'a2')); await arrive(A, barB, yB);
            say('After a restore, input B resumes after barrier 7, so b2 is never read again: lost.', 'bad');
          } },
        { cap: '<b>Option 2, keep processing and snapshot at the last barrier.</b> This is <code>AT_LEAST_ONCE</code> mode. a2 came <i>after</i> barrier 7 but is already in the state. After a restore, source A re-reads a2: <b>counted twice</b>.',
          run: async A => {
            await reset(A, 'Option 2: never block, snapshot at the last barrier (AT_LEAST_ONCE)');
            await A.all(proc(A, 'a1'), proc(A, 'b1')); await arrive(A, barA, yA);
            await A.all(proc(A, 'a2'), proc(A, 'b2')); await arrive(A, barB, yB);
            take('a1, b1,\na2, b2', 'warn');
            say('a2 is after barrier 7 but in the snapshot. After a restore it is read again: counted twice.', 'warn');
          } },
        { cap: '<b>Aligned</b> (the default in <code>EXACTLY_ONCE</code> mode): once barrier 7 arrives on A, input A is <b>blocked</b>. B keeps going until its barrier arrives. Then the snapshot is exactly a1, b1, b2. The price is the time A sat waiting: <b>alignment time</b>.',
          run: async A => {
            await reset(A, 'Aligned: block input A until barrier 7 arrives on B');
            await A.all(proc(A, 'a1'), proc(A, 'b1')); await arrive(A, barA, yA);
            S.tone(qA, 'bad'); await A.show(blocked);
            await proc(A, 'b2'); await arrive(A, barB, yB);
            take('a1, b1, b2', 'ok');
            S.tone(qA, 'muted'); await A.hide(blocked); await A.hide(barA, barB);
            await A.all(proc(A, 'a2'), proc(A, 'b3'));
            say('Exactly the records before both barriers. The price: input A waited (alignment time).', 'ok');
          } },
        { cap: '<b>Unaligned</b>: the snapshot is taken at the <b>first</b> barrier, and the records it overtook (b2, still queued on B) are <b>saved with the checkpoint</b>. Nothing blocks. On a restore, b2 is replayed from the checkpoint, so it counts exactly once.',
          run: async A => {
            await reset(A, 'Unaligned: snapshot at the first barrier, save the overtaken records');
            await A.all(proc(A, 'a1'), proc(A, 'b1')); await arrive(A, barA, yA);
            await A.fly('b2', start.b2, [snap.cx, snap.cy + 26], { tone: 'warn', ms: 800 });
            take('state: a1, b1\n+ in-flight: b2', 'ok');
            await A.hide(barA, barB);
            await A.all(proc(A, 'a2'), proc(A, 'b2'), A.wait(300).then(() => proc(A, 'b3')));
            say('Exactly once without waiting. The price: a bigger checkpoint (state + in-flight records).', 'ok');
          } }
      ];
    }
  });

  /* L10: aligned vs unaligned under backpressure */
  D('aligned-vs-unaligned', {
    title: 'Under backpressure: aligned vs unaligned checkpoints', h: 312,
    build(S) {
      const mk = (y0, name) => {
        lane(S, 20, y0 - 16, name);
        S.box(140, y0, 312, 56, '', { tone: 'muted' });
        S.text(296, y0 + 70, 'full input buffers', { size: 11, fill: '#6f7c98' });
        const recs = [...Array(6)].map((_, i) => S.token(171 + i * 50, y0 + 28, 'r', { tone: 'warn' }));
        const bar = S.token(118, y0 + 28, '7', { shape: 'bar', tone: 'purple', h: 40 });
        const op = S.box(560, y0 - 2, 150, 60, 'Window', { tone: 'busy', sub: 'slow' });
        S.arrow(452, y0 + 28, 558, y0 + 28);
        const tm = S.text(635, y0 + 76, 'alignment: 0 s', { tone: 'warn', weight: 700, size: 12.5 });
        return { recs, bar, op, tm, y: y0 + 28 };
      };
      const a = mk(36, 'ALIGNED'), u = mk(186, 'UNALIGNED');
      const store = S.box(140, 268, 312, 34, 'checkpoint: state + 6 in-flight records', { tone: 'purple', size: 12, hidden: true });
      return [
        { cap: 'Under backpressure the input buffers are full. Barrier 7 sits at the back of the queue in both cases.' },
        { cap: '<b>Aligned</b>: the barrier moves only as fast as the slow operator drains the queue. The checkpoint waits for all of it, and alignment time keeps growing.',
          run: async A => {
            for (let k = 1; k <= 6; k++) {
              const f = a.recs.pop();
              await A.all(A.move(f, 635, a.y, 380).then(() => A.hide(f)), ...a.recs.map(r => A.move(r, r._tx + 50, a.y, 380)), A.move(a.bar, a.bar._tx + 50, a.y, 380));
              A.text(a.tm, `alignment: ${k * 20} s`);
              await A.wait(120);
            }
            await A.move(a.bar, 556, a.y, 500); S.tone(a.op, 'purple'); S.sub(a.op, 'snapshot (late)');
          } },
        { cap: '<b>Unaligned</b>: the barrier overtakes the queued records and reaches the operator right away.',
          run: async A => { await A.path(u.bar, [[140, u.y - 42], [452, u.y - 42], [556, u.y]], 1000); S.tone(u.op, 'purple'); S.sub(u.op, 'snapshot now'); A.text(u.tm, 'alignment: 0 s'); S.tone(u.tm, 'ok'); } },
        { cap: 'The overtaken in-flight records are stored as part of the checkpoint. The checkpoint is fast but bigger. Fixing the bottleneck is still the real cure.',
          run: async A => { await A.show(store); await A.all(u.recs.map((r, i) => A.wait(i * 90).then(() => A.fly('r', [r._tx, u.y], [180 + i * 46, 285], { tone: 'warn', ms: 600 })))); } }
      ];
    }
  });

  /* L10: failure, restore, replay */
  D('recovery-replay', {
    title: 'Crash, restore, replay: exactly-once state', h: 292,
    build(S) {
      lane(S, 20, 14, 'KAFKA PARTITION (offsets)');
      const cx = i => 50 + i * 44;
      const cells = [...Array(12)].map((_, i) => S.box(30 + i * 44, 52, 40, 40, String(100 + i), { size: 11, tone: i < 5 ? 'muted' : 'box', weight: 500 }));
      const ptr = S.token(cx(5), 33, 'read', { tone: 'info' });
      S.rect(cx(5) - 23, 46, 3, 54, { tone: 'purple', fill: C.purple, rx: 1 });
      S.text(cx(5) - 18, 114, 'checkpoint 7: offset 105, count = 5', { anchor: 'start', size: 11.5, tone: 'purple', weight: 700 });
      const job = S.box(580, 30, 200, 90, 'Flink job', { sub: 'count = 5' });
      const sink = S.box(580, 180, 200, 76, 'Non-transactional sink', { sub: 'writes: 0', tone: 'muted' });
      S.arrow(680, 120, 680, 178);
      let n = 5, w = 0;
      const read = async (A, i) => {
        await A.move(ptr, cx(i + 1), 33, 300);
        await A.fly(String(100 + i), [cx(i), 72], [680, 75], { tone: 'warn', ms: 650, w: 34 });
        n++; S.sub(job, 'count = ' + n);
        await A.fly('', [680, 120], [680, 178], { r: 6, tone: 'warn', ms: 350 }); w++; S.sub(sink, 'writes: ' + w);
      };
      return [
        { cap: 'The job counts records from a Kafka partition. Its last completed checkpoint (7) stored <b>offset 105</b> and <b>count = 5</b> together.' },
        { cap: 'Processing goes on: records 105, 106 and 107 are counted (count = 8) and written to an external sink.', run: async A => { for (let i = 5; i <= 7; i++) await read(A, i); } },
        { cap: 'Then the TaskManager crashes. Count = 8 was never checkpointed.', run: async A => { S.tone(job, 'bad'); S.sub(job, 'TaskManager lost!'); await A.blink(job, 2); } },
        { cap: 'Restore: the state goes back to count = 5 and the source <b>rewinds</b> to offset 105, both taken from checkpoint 7.',
          run: async A => { S.tone(job, 'warn'); n = 5; S.sub(job, 'restored: count = 5'); await A.move(ptr, cx(5), 33, 900); } },
        { cap: 'Records 105 to 107 are replayed. Flink state ends at count = 8, counted exactly once. The non-transactional sink got them twice: end-to-end exactly-once needs a transactional or idempotent sink.',
          run: async A => { for (let i = 5; i <= 7; i++) await read(A, i); S.tone(job, 'ok'); S.tone(sink, 'warn'); S.sub(sink, 'writes: 6 (3 duplicates)'); } }
      ];
    }
  });

  /* L10: savepoint + uid */
  D('savepoint-upgrade', {
    title: 'Upgrading with a savepoint: state is matched by uid', h: 262,
    build(S) {
      const v1 = S.box(20, 50, 200, 120, 'Job v1 · parallelism 2', { corner: true, tone: 'info' });
      const c1 = S.box(33, 92, 174, 36, 'uid: per-minute-total', { size: 11.5, mono: true });
      const sp = S.box(305, 85, 170, 60, 'savepoint-abc123', { sub: 'owned by you', tone: 'muted', mono: true, size: 12 });
      S.arrow(220, 115, 303, 115, { label: 'flink stop', ly: -14, lmono: true });
      const v2 = S.box(580, 30, 205, 180, 'Job v2 · parallelism 4', { corner: true, tone: 'info', hidden: true });
      const c2 = S.box(595, 70, 175, 36, 'uid: per-minute-total', { size: 11.5, mono: true, hidden: true });
      const c3 = S.box(595, 140, 175, 36, 'generated id 7f3a…', { size: 11.5, mono: true, tone: 'bad', hidden: true });
      const ar2 = S.arrow(475, 115, 578, 115, { label: 'flink run -s', ly: -14, lmono: true, hidden: true });
      const fail = S.text(682, 230, 'state cannot be mapped', { tone: 'bad', weight: 700, size: 12, hidden: true });
      return [
        { cap: '<code>flink stop --savepointPath</code>: the job writes a savepoint and stops cleanly. State is stored per operator <b>uid</b>.',
          run: async A => { await A.fly('state', [c1.cx, c1.cy], [sp.cx, sp.cy], { tone: 'purple', ms: 1000 }); S.tone(sp, 'purple'); S.tone(v1, 'muted'); S.label(v1, 'Job v1 · STOPPED'); } },
        { cap: 'You own the savepoint, so Flink never deletes it. Deploy new code, a new parallelism, or even a new Flink version.', run: A => A.show(v2, c2, ar2) },
        { cap: '<code>flink run -s …</code>: state is matched to operators by uid. Same uid, so the state is restored (and redistributed to 4 subtasks by key group).',
          run: async A => { await A.fly('state', [sp.cx, sp.cy], [c2.cx, c2.cy], { tone: 'purple', ms: 900 }); S.tone(c2, 'ok'); } },
        { cap: 'Without an explicit <code>.uid()</code>, the operator ID is generated from the graph. Insert one map and it changes, and the old state has nowhere to go.',
          run: async A => { await A.show(c3); const t = await A.fly('state', [sp.cx, sp.cy], [c3.L - 8, c3.cy], { tone: 'purple', keep: true, ms: 800 }); S.tone(t, 'bad'); await A.move(t, sp.R - 10, sp.B - 4, 700); await A.show(fail); } }
      ];
    }
  });
})(window.FA);
