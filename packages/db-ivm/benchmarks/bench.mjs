// IVM benchmark driver for @tanstack/db-ivm (lib id: dbivm).
// Implements SPEC.md v1.0 workloads b1|b2|b3. All checksummed math is
// integer-only (JS numbers < 2^53). The engine (D2 graph) maintains every
// derived view; the driver only generates events, feeds inputs, runs the
// graph, and materializes engine output deltas into read models.
import { D2, map, filter, innerJoin, reduce, output, groupBy, groupByOperators } from '../dist/esm/index.js'
import { readFileSync } from 'node:fs'

// DBIVM_AGG=groupby uses the groupBy(sum/count) aggregate layer (the path the
// experimental package's incremental-aggregate fast path targets); the default
// 'reduce' mode uses hand-rolled map+reduce (fastest path on stock 0.1.18).
const AGG = ['groupby', 'groupby-fused'].includes(process.env.DBIVM_AGG)
  ? process.env.DBIVM_AGG
  : 'reduce'
process.stderr.write(`agg_mode=${AGG}\n`) // audit which path actually ran

const U32 = 2 ** 32

// ---------------------------------------------------------------------------
// PRNG: xorshift32 per SPEC.md
// ---------------------------------------------------------------------------
function mkRng(seed) {
  let s = seed >>> 0
  if (s === 0) throw new Error('seed 0')
  return {
    next() {
      s = (s ^ (s << 13)) >>> 0
      s = (s ^ (s >>> 17)) >>> 0
      s = (s ^ (s << 5)) >>> 0
      return s
    },
    rand(n) {
      return this.next() % n
    },
  }
}

function prngSelfTest() {
  const vectors = [
    [0x12345678, [2274908837, 358294691, 1210119364]],
    [0x00c0ffee, [4170923632, 1979402906, 2309528846]],
    [0x000beef1, [3345740667, 2577215705, 3477597274]],
    [0x00facade, [1837492174, 4277510512, 296421309]],
    [0x5eed5eed, [1394608853, 489357032, 470560243]],
  ]
  for (const [seed, expect] of vectors) {
    const r = mkRng(seed)
    for (const e of expect) {
      const got = r.next()
      if (got !== e) {
        process.stderr.write(`PRNG self-test FAILED seed=${seed}: got ${got} want ${e}\n`)
        process.exit(1)
      }
    }
  }
}

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------
const envInt = (k, d) => {
  const v = process.env[k]
  return v !== undefined && v !== '' ? parseInt(v, 10) : d
}

function procStatusKb(field) {
  try {
    const t = readFileSync('/proc/self/status', 'utf8')
    const m = t.match(new RegExp(`${field}:\\s+(\\d+) kB`))
    if (m) return parseInt(m[1], 10)
  } catch {
    /* not linux (local dev) */
  }
  return null
}
const peakRssKb = () => procStatusKb('VmHWM') ?? Math.floor(process.memoryUsage.rss() / 1024)
const rssKb = () => procStatusKb('VmRSS') ?? Math.floor(process.memoryUsage.rss() / 1024)
const heapKb = () => Math.floor(process.memoryUsage().heapUsed / 1024)


// Expected checksums (computed by reference.mjs) for known configurations.
// Key: bench + the parameters that affect the event stream.
const EXPECTED = {
  'b1:2000000': 4152682366, 'b1:1000000': 436775785, 'b1:500000': 2058046157,
  'b1:200000': 396194399, 'b1:100000': 126020118,
  'b2:1000000:200': 1880887285, 'b2:500000:50': 813501120, 'b2:100000:20': 1854419216,
  'b3:5000:1500': 623072121, 'b3:1000:90': 194645307,
  'b4': 3906238782, 'b5': 1029952272,
}

function expectedFor(bench) {
  if (bench === 'b1') return EXPECTED[`b1:${envInt('B1_N', 2000000)}`]
  if (bench === 'b2') return EXPECTED[`b2:${envInt('B2_ORDERS', 1000000)}:${envInt('B2_BATCHES', 200)}`]
  if (bench === 'b3') return EXPECTED[`b3:${envInt('B3_RATE', 5000)}:${envInt('B3_TICKS', 1500)}`]
  return EXPECTED[bench]
}

const LIB_ID = process.env.LIB_ID || 'dbivm'
function emitResult(bench, kv) {
  let line = `RESULT bench=${bench} lib=${LIB_ID}`
  for (const k of Object.keys(kv)) line += ` ${k}=${kv[k]}`
  process.stdout.write(line + '\n')
  const expected = expectedFor(bench)
  if (expected === undefined) {
    process.stderr.write(`checksum ${kv.checksum} (no reference for this configuration — run reference.mjs to compute one)\n`)
  } else if (kv.checksum === expected) {
    process.stderr.write(`checksum OK (${expected})\n`)
  } else {
    process.stderr.write(`checksum MISMATCH: got ${kv.checksum}, expected ${expected}\n`)
    process.exitCode = 3
  }
}

function finalKv(cks, wallMs, extra) {
  const cpu = process.cpuUsage()
  return {
    checksum: cks,
    wall_ms: Math.round(wallMs),
    peak_rss_kb: peakRssKb(),
    cpu_user_ms: Math.round(cpu.user / 1000),
    cpu_sys_ms: Math.round(cpu.system / 1000),
    ...extra,
  }
}

// ---------------------------------------------------------------------------
// B1 — trading dashboard: per-symbol aggregation, one txn per trade
// ---------------------------------------------------------------------------
function b1() {
  const N = envInt('B1_N', 2000000)
  const SYMS = 1000
  const t0 = performance.now()

  const graph = new D2()
  // raw trade rows: [trade_id, symbol, packed] where
  // packed = side<<21 | qty<<14 | price   (price<16384, qty<128, side<2)
  const trades = graph.newInput()

  const symView = new Array(SYMS).fill(null)
  let globalNotional = 0

  if (AGG === 'groupby') {
    const { sum, count } = groupByOperators
    const qtyOf = (r) => (r[2] >>> 14) & 127
    // engine view 1: per-symbol aggregates via groupBy (fast path in exp pkg)
    const perSym = trades.pipe(
      groupBy((r) => ({ s: r[1] }), {
        cnt: count(),
        position: sum((r) => (r[2] >>> 21 === 1 ? -qtyOf(r) : qtyOf(r))),
        notional: sum((r) => qtyOf(r) * (r[2] & 16383)),
        volume: sum((r) => qtyOf(r)),
      }),
    )
    perSym.pipe(
      output((msg) => {
        const inner = msg.getInner()
        for (let i = 0; i < inner.length; i++) {
          const [[, v], m] = inner[i]
          if (m > 0) symView[v.s] = v
          else if (symView[v.s] === v) symView[v.s] = null
        }
      }),
    )
    // engine view 2: global total notional (second-level groupBy)
    perSym.pipe(
      groupBy(() => ({ g: 0 }), { total: sum((d) => d[1].notional) }),
      output((msg) => {
        const inner = msg.getInner()
        for (let i = 0; i < inner.length; i++) {
          if (inner[i][1] > 0) globalNotional = inner[i][0][1].total
        }
      }),
    )
  } else {
    // engine view 1: per-symbol [count, position, notional, volume]
    const perSym = trades.pipe(
      map((r) => [r[1], [r[0], r[2]]]), // key by symbol; value [id, packed] hits the prefix fast path
      reduce((vals) => {
        let count = 0
        let position = 0
        let notional = 0
        let volume = 0
        for (let i = 0; i < vals.length; i++) {
          const m = vals[i][1]
          const p = vals[i][0][1]
          const price = p & 16383
          const qty = (p >>> 14) & 127
          count += m
          volume += qty * m
          position += (p >>> 21 === 1 ? -qty : qty) * m
          notional += qty * price * m
        }
        if (count === 0) return []
        return [[[count, position, notional, volume], 1]]
      }),
    )
    perSym.pipe(
      output((msg) => {
        const inner = msg.getInner()
        for (let i = 0; i < inner.length; i++) {
          const [[sym, agg], m] = inner[i]
          if (m > 0) symView[sym] = agg
          else if (symView[sym] === agg) symView[sym] = null
        }
      }),
    )
    // engine view 2: global total notional (second-level reduce inside engine)
    perSym.pipe(
      map(([sym, agg]) => [0, [sym, agg[2]]]), // [sym, notional]: prefix fast path again
      reduce((vals) => {
        let total = 0
        for (let i = 0; i < vals.length; i++) total += vals[i][0][1] * vals[i][1]
        return [[total, 1]]
      }),
      output((msg) => {
        const inner = msg.getInner()
        for (let i = 0; i < inner.length; i++) {
          if (inner[i][1] > 0) globalNotional = inner[i][0][1]
        }
      }),
    )
  }

  graph.finalize()

  const rng = mkRng(0x12345678)
  let cks = 0
  let observed = 0
  for (let i = 0; i < N; i++) {
    const symbol = rng.rand(1000)
    const side = rng.rand(2)
    const qty = 1 + rng.rand(100)
    const price = 1000 + rng.rand(10000)
    trades.sendData([[[i, symbol, (side << 21) | (qty << 14) | price], 1]])
    graph.run()
    observed = globalNotional // mandatory observation each step
    if ((i + 1) % 100000 === 0) cks = (cks + (observed % U32)) % U32
  }

  const wall = performance.now() - t0
  emitResult('b1', finalKv(cks, wall, { updates_per_s: Math.floor((N * 1000) / Math.max(1, wall)) }))
}

// ---------------------------------------------------------------------------
// B2 — order analytics: join + group-by under batched churn
// ---------------------------------------------------------------------------
function b2() {
  const C = 100000
  const O = envInt('B2_ORDERS', 1000000)
  const B = envInt('B2_BATCHES', 200)
  const t0 = performance.now()

  const graph = new D2()
  // customers input rows: [customer_id, region]  (already join-keyed)
  const customers = graph.newInput()
  // orders input rows: [order_id, customer_id, packed] with packed = amount*2 + completed
  const orders = graph.newInput()

  const regionView = new Array(10).fill(null) // region -> [revenue, order_count] (or groupBy row obj)
  if (AGG === 'groupby-fused') {
    // Same views/semantics as groupby mode, but with innerJoin -> map -> groupBy
    // adjacent in ONE pipe() call — the shape exp4's fusion pattern-matches.
    const { sum, count } = groupByOperators
    orders.pipe(
      map((r) => [r[1], [r[0], r[2]]]),
      filter((kv) => (kv[1][1] & 1) === 1),
      innerJoin(customers),
      map((d) => ({ r: d[1][1], amt: d[1][0][1] >>> 1 })),
      groupBy((x) => ({ r: x.r }), { revenue: sum((x) => x.amt), cnt: count() }),
      output((msg) => {
        const inner = msg.getInner()
        for (let i = 0; i < inner.length; i++) {
          const [[, v], m] = inner[i]
          if (m > 0) regionView[v.r] = [v.revenue, v.cnt]
          else if (regionView[v.r] !== null && regionView[v.r][0] === v.revenue && regionView[v.r][1] === v.cnt)
            regionView[v.r] = null
        }
      }),
    )
  }
  const joined = AGG === 'groupby-fused' ? null : orders.pipe(
    map((r) => [r[1], [r[0], r[2]]]), // key by customer FK; value [order_id, packed] (prefix fast path)
    filter((kv) => (kv[1][1] & 1) === 1), // completed only, BEFORE the join
    innerJoin(customers), // -> [cust, [[order_id, packed], region]]
  )
  if (AGG === 'groupby-fused') {
    // graph already built above
  } else if (AGG === 'groupby') {
    const { sum, count } = groupByOperators
    joined.pipe(
      groupBy((d) => ({ r: d[1][1] }), {
        revenue: sum((d) => d[1][0][1] >>> 1),
        cnt: count(),
      }),
      output((msg) => {
        const inner = msg.getInner()
        for (let i = 0; i < inner.length; i++) {
          const [[, v], m] = inner[i]
          if (m > 0) regionView[v.r] = [v.revenue, v.cnt]
          else if (regionView[v.r] !== null && regionView[v.r][0] === v.revenue && regionView[v.r][1] === v.cnt)
            regionView[v.r] = null
        }
      }),
    )
  } else {
    joined.pipe(
      map((kv) => [kv[1][1], [kv[1][0][0], kv[1][0][1] >>> 1]]), // -> [region, [order_id, amount]]
      reduce((vals) => {
        let revenue = 0
        let count = 0
        for (let i = 0; i < vals.length; i++) {
          const m = vals[i][1]
          revenue += vals[i][0][1] * m
          count += m
        }
        if (count === 0) return []
        return [[[revenue, count], 1]]
      }),
      output((msg) => {
        const inner = msg.getInner()
        for (let i = 0; i < inner.length; i++) {
          const [[region, agg], m] = inner[i]
          if (m > 0) regionView[region] = agg
          else if (regionView[region] === agg) regionView[region] = null
        }
      }),
    )
  }
  graph.finalize()

  // driver bookkeeping (lean typed arrays) — needed only to ISSUE retractions
  const cap = O + B * 1000 + 8
  const ocust = new Int32Array(cap)
  const oamt = new Int32Array(cap)
  const odone = new Uint8Array(cap)
  const region = new Uint8Array(C)
  let count = 0

  let cks = 0
  const foldRegions = () => {
    let w = 0
    for (let r = 0; r < 10; r++) {
      const row = regionView[r]
      const rev = row === null ? 0 : row[0]
      w += (r + 1) * (rev % U32)
    }
    cks = (cks + (w % U32)) % U32
  }

  // ---- phase 1: load (single logical transaction, one run) ----
  {
    const rng = mkRng(0x00c0ffee)
    const batch = []
    for (let i = 0; i < C; i++) {
      const r = rng.rand(10)
      region[i] = r
      batch.push([[i, r], 1])
    }
    customers.sendData(batch)
  }
  {
    const rng = mkRng(0x000beef1)
    const CHUNK = 100000
    let batch = []
    for (let i = 0; i < O; i++) {
      const cust = rng.rand(C)
      const amt = 100 + rng.rand(99900)
      const done = rng.rand(10) < 7 ? 1 : 0
      ocust[count] = cust
      oamt[count] = amt
      odone[count] = done
      count++
      batch.push([[i, cust, amt * 2 + done], 1])
      if (batch.length === CHUNK) {
        orders.sendData(batch)
        batch = []
      }
    }
    if (batch.length > 0) orders.sendData(batch)
  }
  graph.run()
  const loadMs = performance.now() - t0
  foldRegions()

  // ---- phase 2: incremental batches ----
  const t1 = performance.now()
  const rng = mkRng(0x00facade)
  for (let b = 0; b < B; b++) {
    const orderChanges = []
    const custChanges = []
    for (let e = 0; e < 1000; e++) {
      const roll = rng.rand(100)
      if (roll < 50) {
        // new order
        const cust = rng.rand(C)
        const amt = 100 + rng.rand(99900)
        const done = rng.rand(10) < 7 ? 1 : 0
        const id = count
        ocust[id] = cust
        oamt[id] = amt
        odone[id] = done
        count++
        orderChanges.push([[id, cust, amt * 2 + done], 1])
      } else if (roll < 80) {
        // status flip: retract current row, insert flipped
        const j = rng.rand(count)
        const cust = ocust[j]
        const packedOld = oamt[j] * 2 + odone[j]
        odone[j] ^= 1
        orderChanges.push([[j, cust, packedOld], -1])
        orderChanges.push([[j, cust, oamt[j] * 2 + odone[j]], 1])
      } else {
        // customer region change (churn even if equal)
        const cust = rng.rand(C)
        const nr = rng.rand(10)
        custChanges.push([[cust, region[cust]], -1])
        region[cust] = nr
        custChanges.push([[cust, nr], 1])
      }
    }
    if (orderChanges.length > 0) orders.sendData(orderChanges)
    if (custChanges.length > 0) customers.sendData(custChanges)
    graph.run()
    foldRegions()
  }
  const incrMs = performance.now() - t1

  const wall = performance.now() - t0
  emitResult('b2', finalKv(cks, wall, { load_ms: Math.round(loadMs), incr_ms: Math.round(incrMs) }))
}

// ---------------------------------------------------------------------------
// B3 — telemetry soak: sliding window, wall-clock paced
// ---------------------------------------------------------------------------
async function b3() {
  const H = 10000
  const W = 60
  const R = envInt('B3_RATE', 5000)
  const T = envInt('B3_TICKS', 1500)
  const noPace = process.env.DBIVM_NO_PACE === '1' // local debugging only
  const t0 = performance.now()

  const graph = new D2()
  // raw reading rows: [reading_id, host, value]
  const readings = graph.newInput()

  const hostView = new Map()
  let globalSum = 0
  let hotHosts = 0

  if (AGG === 'groupby') {
    const { sum, count } = groupByOperators
    // engine view 1: per-host windowed count/sum via groupBy
    const perHost = readings.pipe(
      groupBy((r) => ({ h: r[1] }), { c: count(), s: sum((r) => r[2]) }),
    )
    perHost.pipe(
      output((msg) => {
        const inner = msg.getInner()
        for (let i = 0; i < inner.length; i++) {
          const [[, v], m] = inner[i]
          if (m > 0) hostView.set(v.h, v)
          else if (hostView.get(v.h) === v) hostView.delete(v.h)
        }
      }),
    )
    // engine view 2: global window sum (second-level groupBy)
    perHost.pipe(
      groupBy(() => ({ g: 0 }), { t: sum((d) => d[1].s) }),
      output((msg) => {
        const inner = msg.getInner()
        for (let i = 0; i < inner.length; i++) {
          if (inner[i][1] > 0) globalSum = inner[i][0][1].t
        }
      }),
    )
    // engine view 3: hot_hosts (filter + counting groupBy)
    perHost.pipe(
      filter((d) => d[1].s > 550 * d[1].c),
      groupBy(() => ({ g: 0 }), { c: count() }),
      output((msg) => {
        const inner = msg.getInner()
        for (let i = 0; i < inner.length; i++) {
          if (inner[i][1] > 0) hotHosts = inner[i][0][1].c
        }
      }),
    )
  } else {
    // engine view 1: per-host windowed [count, sum]
    const perHost = readings.pipe(
      map((r) => [r[1], [r[0], r[2]]]), // key by host; value [reading_id, value] (prefix fast path)
      reduce((vals) => {
        let c = 0
        let s = 0
        for (let i = 0; i < vals.length; i++) {
          const m = vals[i][1]
          c += m
          s += vals[i][0][1] * m
        }
        if (c === 0) return []
        return [[[c, s], 1]]
      }),
    )
    perHost.pipe(
      output((msg) => {
        const inner = msg.getInner()
        for (let i = 0; i < inner.length; i++) {
          const [[h, agg], m] = inner[i]
          if (m > 0) hostView.set(h, agg)
          else if (hostView.get(h) === agg) hostView.delete(h)
        }
      }),
    )
    // engine view 2: global window sum
    perHost.pipe(
      map(([h, agg]) => [0, [h, agg[1]]]),
      reduce((vals) => {
        let t = 0
        for (let i = 0; i < vals.length; i++) t += vals[i][0][1] * vals[i][1]
        return [[t, 1]]
      }),
      output((msg) => {
        const inner = msg.getInner()
        for (let i = 0; i < inner.length; i++) {
          if (inner[i][1] > 0) globalSum = inner[i][0][1]
        }
      }),
    )
    // engine view 3: hot_hosts = #hosts with windowed sum > 550*count
    perHost.pipe(
      filter(([, agg]) => agg[1] > 550 * agg[0]),
      map(([h]) => [0, [h, 1]]),
      reduce((vals) => {
        let c = 0
        for (let i = 0; i < vals.length; i++) c += vals[i][1]
        return [[c, 1]]
      }),
      output((msg) => {
        const inner = msg.getInner()
        for (let i = 0; i < inner.length; i++) {
          if (inner[i][1] > 0) hotHosts = inner[i][0][1]
        }
      }),
    )
  }

  graph.finalize()

  // ring buffer of the last W ticks (driver-side, typed, preallocated)
  const ringH = []
  const ringV = []
  for (let i = 0; i < W; i++) {
    ringH.push(new Uint16Array(R))
    ringV.push(new Uint16Array(R))
  }

  const rng = mkRng(0x5eed5eed)
  let cks = 0
  let ticksLate = 0
  let maxStepMs = 0
  let observed = 0
  const start = performance.now()

  for (let t = 0; t < T; t++) {
    const stepStart = performance.now()
    const slot = t % W
    const hs = ringH[slot]
    const vs = ringV[slot]
    const changes = []
    if (t >= W) {
      // retract the readings of tick t-W (exact rows via ring buffer)
      const idBase = (t - W) * R
      for (let i = 0; i < R; i++) changes.push([[idBase + i, hs[i], vs[i]], -1])
    }
    const idBase = t * R
    for (let i = 0; i < R; i++) {
      const h = rng.rand(H)
      const v = rng.rand(1000)
      hs[i] = h
      vs[i] = v
      changes.push([[idBase + i, h, v], 1])
    }
    readings.sendData(changes)
    graph.run()
    observed = hotHosts // mandatory observation each tick

    if ((t + 1) % 10 === 0) {
      cks = (cks + (((globalSum % U32) + observed) % U32)) % U32
      const ts = Math.round((performance.now() - start) / 1000)
      process.stdout.write(`SAMPLE t_s=${ts} rss_kb=${rssKb()} heap_kb=${heapKb()}\n`)
    }

    const now = performance.now()
    const stepMs = now - stepStart
    if (stepMs > maxStepMs) maxStepMs = stepMs
    const deadline = start + (t + 1) * 1000
    if (now > deadline) {
      ticksLate++ // overran; continue immediately, no catch-up
    } else if (!noPace) {
      await new Promise((resolve) => setTimeout(resolve, deadline - now))
    }
  }

  const wall = performance.now() - t0
  emitResult('b3', finalKv(cks, wall, { ticks_late: ticksLate, max_step_ms: Math.ceil(maxStepMs) }))
}


// ---------------------------------------------------------------------------
// B4 — ad attribution: high-fanout join, object rows, 2-prop group key
// ---------------------------------------------------------------------------
function b4() {
  const C = 2000
  const K = 200000
  const B = 100
  const t0 = performance.now()

  const graph = new D2()
  const campaigns = graph.newInput() // [campaign_id, {a, r}]
  const clicks = graph.newInput() // [campaign_id, {id, cost}]  (object value: no prefix path)

  const { sum, count } = groupByOperators
  const cellView = new Map() // keyString -> [a, r, spend]
  clicks.pipe(
    innerJoin(campaigns), // [campaign, [{id,cost}, {a,r}]]
    map((d) => ({ a: d[1][1].a, r: d[1][1].r, cost: d[1][0].cost })),
    groupBy((x) => ({ a: x.a, r: x.r }), { spend: sum((x) => x.cost), n: count() }),
    output((msg) => {
      const inner = msg.getInner()
      for (let i = 0; i < inner.length; i++) {
        const [[ks, v], m] = inner[i]
        if (m > 0) cellView.set(ks, [v.a, v.r, v.spend])
        else {
          const cur = cellView.get(ks)
          if (cur && cur[2] === v.spend) cellView.delete(ks)
        }
      }
    }),
  )
  graph.finalize()

  const cadv = new Uint8Array(C)
  const creg = new Uint8Array(C)
  let ck = 0
  const fold = () => {
    let w = 0
    for (const [, [a, r, spend]] of cellView) {
      if (spend > 0) w += (a + 1) * (r + 1) * (spend % U32)
    }
    ck = (ck + (w % U32)) % U32
  }

  {
    const rng = mkRng(0x0ad0001)
    const batch = []
    for (let i = 0; i < C; i++) {
      cadv[i] = rng.rand(50)
      creg[i] = rng.rand(8)
      batch.push([[i, { a: cadv[i], r: creg[i] }], 1])
    }
    campaigns.sendData(batch)
  }
  let clickId = 0
  {
    const rng = mkRng(0x0ad0002)
    const batch = []
    for (let i = 0; i < K; i++) {
      batch.push([[rng.rand(C), { id: clickId++, cost: 1 + rng.rand(500) }], 1])
    }
    clicks.sendData(batch)
  }
  graph.run()
  const loadMs = performance.now() - t0
  fold()

  const t1 = performance.now()
  {
    const rng = mkRng(0x0ad0003)
    for (let b = 0; b < B; b++) {
      const clickChanges = []
      const campChanges = []
      for (let e = 0; e < 200; e++) {
        const roll = rng.rand(100)
        if (roll < 60) {
          clickChanges.push([[rng.rand(C), { id: clickId++, cost: 1 + rng.rand(500) }], 1])
        } else {
          const c = rng.rand(C)
          const na = rng.rand(50)
          const nr = rng.rand(8)
          campChanges.push([[c, { a: cadv[c], r: creg[c] }], -1])
          cadv[c] = na
          creg[c] = nr
          campChanges.push([[c, { a: na, r: nr }], 1])
        }
      }
      if (clickChanges.length > 0) clicks.sendData(clickChanges)
      if (campChanges.length > 0) campaigns.sendData(campChanges)
      graph.run()
      if ((b + 1) % 10 === 0) fold()
    }
  }
  const incrMs = performance.now() - t1
  const wall = performance.now() - t0
  emitResult('b4', finalKv(ck, wall, { load_ms: Math.round(loadMs), incr_ms: Math.round(incrMs) }))
}

// ---------------------------------------------------------------------------
// B5 — sensor rollup: string keys, max aggregate (generic reduce path)
// ---------------------------------------------------------------------------
function b5() {
  const S = 5000
  const R = 150000
  const B = 100
  const t0 = performance.now()

  const graph = new D2()
  const readings = graph.newInput() // {rid, s: 's<id>', v}

  const { max, count } = groupByOperators
  const sensorView = new Map() // keyString -> [peak, n]
  readings.pipe(
    groupBy((x) => ({ s: x.s }), { n: count(), peak: max((x) => x.v) }),
    output((msg) => {
      const inner = msg.getInner()
      for (let i = 0; i < inner.length; i++) {
        const [[ks, v], m] = inner[i]
        if (m > 0) sensorView.set(ks, [v.peak, v.n])
        else {
          const cur = sensorView.get(ks)
          if (cur && cur[0] === v.peak && cur[1] === v.n) sensorView.delete(ks)
        }
      }
    }),
  )
  graph.finalize()

  const cap = R + B * 300
  const rsensor = new Uint16Array(cap)
  const rvalue = new Uint32Array(cap)
  const alive = new Uint8Array(cap)
  let rcount = 0
  const readingRow = (j) => ({ rid: j, s: `s` + rsensor[j], v: rvalue[j] })
  let ck = 0
  const fold = () => {
    let w = 0
    for (const [, [peak, n]] of sensorView) w += peak + n
    ck = (ck + (w % U32)) % U32
  }

  {
    const rng = mkRng(0x5e50001)
    const batch = []
    for (let i = 0; i < R; i++) {
      rsensor[rcount] = rng.rand(S)
      rvalue[rcount] = rng.rand(100000)
      alive[rcount] = 1
      batch.push([readingRow(rcount), 1])
      rcount++
    }
    readings.sendData(batch)
  }
  graph.run()
  const loadMs = performance.now() - t0
  fold()

  const t1 = performance.now()
  {
    const rng = mkRng(0x5e50002)
    for (let b = 0; b < B; b++) {
      const changes = []
      for (let e = 0; e < 300; e++) {
        const roll = rng.rand(100)
        if (roll < 70) {
          rsensor[rcount] = rng.rand(S)
          rvalue[rcount] = rng.rand(100000)
          alive[rcount] = 1
          changes.push([readingRow(rcount), 1])
          rcount++
        } else {
          const j = rng.rand(rcount)
          if (alive[j]) {
            alive[j] = 0
            changes.push([readingRow(j), -1])
          }
        }
      }
      if (changes.length > 0) readings.sendData(changes)
      graph.run()
      if ((b + 1) % 10 === 0) fold()
    }
  }
  const incrMs = performance.now() - t1
  const wall = performance.now() - t0
  emitResult('b5', finalKv(ck, wall, { load_ms: Math.round(loadMs), incr_ms: Math.round(incrMs) }))
}

// ---------------------------------------------------------------------------
prngSelfTest()
const which = process.argv[2]
if (which === 'b1') b1()
else if (which === 'b2') b2()
else if (which === 'b3') await b3()
else if (which === 'b4') b4()
else if (which === 'b5') b5()
else {
  process.stderr.write('usage: bench b1|b2|b3|b4|b5\n')
  process.exit(2)
}
