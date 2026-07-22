// Reference (non-incremental) implementation of SPEC.md v1.0.
// Produces ground-truth checksums with plain hashmap math.
// Usage: node ref.mjs <b1|b2|b3> [env overrides as in spec]

function mkRng(seed) {
  let s = seed >>> 0;
  if (s === 0) throw new Error('seed 0');
  return {
    next() {
      s ^= (s << 13) >>> 0; s >>>= 0;
      s ^= s >>> 17;
      s ^= (s << 5) >>> 0; s >>>= 0;
      return s;
    },
    rand(n) { return this.next() % n; },
  };
}

const U32 = 2 ** 32;
const addCk = (c, x) => (c + (x % U32)) % U32;

function b1() {
  const N = parseInt(process.env.B1_N || '2000000', 10);
  const rng = mkRng(0x12345678);
  const notional = new Float64Array(1000); // integer-valued; f64 exact < 2^53
  let total = 0, ck = 0;
  for (let i = 0; i < N; i++) {
    const symbol = rng.rand(1000);
    const side = rng.rand(2);
    const qty = 1 + rng.rand(100);
    const price = 1000 + rng.rand(10000);
    void side;
    notional[symbol] += qty * price;
    total += qty * price;
    if ((i + 1) % 100000 === 0) ck = addCk(ck, total);
  }
  console.log(`REF b1 N=${N} checksum=${ck}`);
}

function b2() {
  const C = 100000;
  const O = parseInt(process.env.B2_ORDERS || '1000000', 10);
  const B = parseInt(process.env.B2_BATCHES || '200', 10);
  const region = new Uint8Array(C);
  {
    const rng = mkRng(0x00C0FFEE);
    for (let i = 0; i < C; i++) region[i] = rng.rand(10);
  }
  // order store (driver state): customer, amount, completed?
  const cap = O + B * 1000 + 8;
  const ocust = new Uint32Array(cap);
  const oamt = new Uint32Array(cap);
  const odone = new Uint8Array(cap);
  let count = 0;
  const revenue = new Float64Array(10); // per-region revenue over completed
  const compRev = new Float64Array(C); // per-customer completed revenue
  const insertOrder = (cust, amt, done) => {
    ocust[count] = cust; oamt[count] = amt; odone[count] = done;
    if (done) { revenue[region[cust]] += amt; compRev[cust] += amt; }
    count++;
  };
  {
    const rng = mkRng(0x000BEEF1);
    for (let i = 0; i < O; i++) {
      const cust = rng.rand(C);
      const amt = 100 + rng.rand(99900);
      const done = rng.rand(10) < 7 ? 1 : 0;
      insertOrder(cust, amt, done);
    }
  }
  const regionCk = () => {
    let w = 0;
    for (let r = 0; r < 10; r++) w += (r + 1) * (revenue[r] % U32);
    return w % U32;
  };
  let ck = addCk(0, regionCk()); // after load
  {
    const rng = mkRng(0x00FACADE);
    for (let b = 0; b < B; b++) {
      for (let e = 0; e < 1000; e++) {
        const roll = rng.rand(100);
        if (roll < 50) {
          const cust = rng.rand(C);
          const amt = 100 + rng.rand(99900);
          const done = rng.rand(10) < 7 ? 1 : 0;
          insertOrder(cust, amt, done);
        } else if (roll < 80) {
          const j = rng.rand(count);
          const c = ocust[j];
          if (odone[j]) { revenue[region[c]] -= oamt[j]; compRev[c] -= oamt[j]; odone[j] = 0; }
          else { revenue[region[c]] += oamt[j]; compRev[c] += oamt[j]; odone[j] = 1; }
        } else {
          const cust = rng.rand(C);
          const nr = rng.rand(10);
          const or_ = region[cust];
          if (nr !== or_) {
            revenue[or_] -= compRev[cust]; revenue[nr] += compRev[cust];
          }
          region[cust] = nr;
        }
      }
      ck = addCk(ck, regionCk());
    }
  }
  console.log(`REF b2 O=${O} B=${B} checksum=${ck}`);
}

function b3() {
  const H = 10000, W = 60;
  const R = parseInt(process.env.B3_RATE || '5000', 10);
  const T = parseInt(process.env.B3_TICKS || '1500', 10);
  const rng = mkRng(0x5EED5EED);
  const cnt = new Float64Array(H), sum = new Float64Array(H);
  let gsum = 0, ck = 0;
  // ring buffer of last W ticks
  const ringH = Array.from({ length: W }, () => new Uint16Array(R));
  const ringV = Array.from({ length: W }, () => new Uint16Array(R));
  for (let t = 0; t < T; t++) {
    const slot = t % W;
    if (t >= W) {
      const hs = ringH[slot], vs = ringV[slot];
      for (let i = 0; i < R; i++) { cnt[hs[i]]--; sum[hs[i]] -= vs[i]; gsum -= vs[i]; }
    }
    const hs = ringH[slot], vs = ringV[slot];
    for (let i = 0; i < R; i++) {
      const h = rng.rand(H), v = rng.rand(1000);
      hs[i] = h; vs[i] = v;
      cnt[h]++; sum[h] += v; gsum += v;
    }
    if ((t + 1) % 10 === 0) {
      let hot = 0;
      for (let h = 0; h < H; h++) if (sum[h] > 550 * cnt[h]) hot++;
      ck = addCk(ck, (gsum % U32 + hot) % U32);
    }
  }
  console.log(`REF b3 R=${R} T=${T} checksum=${ck}`);
}


function b4() {
  // B4 "ad attribution": clicks join campaigns (fanout ~100), group by
  // 2-prop key {a: advertiser, r: region}, spend=sum(cost), n=count.
  const C = 2000, K = 200000, B = 100
  const cadv = new Uint8Array(C), creg = new Uint8Array(C)
  {
    const rng = mkRng(0x0ad0001)
    for (let i = 0; i < C; i++) { cadv[i] = rng.rand(50); creg[i] = rng.rand(8) }
  }
  const spendByCampaign = new Float64Array(C)
  const countByCampaign = new Float64Array(C)
  const cellSpend = new Float64Array(50 * 8), cellCount = new Float64Array(50 * 8)
  const cellOf = (c) => cadv[c] * 8 + creg[c]
  const addClick = (c, cost) => {
    spendByCampaign[c] += cost; countByCampaign[c] += 1
    cellSpend[cellOf(c)] += cost; cellCount[cellOf(c)] += 1
  }
  {
    const rng = mkRng(0x0ad0002)
    for (let i = 0; i < K; i++) addClick(rng.rand(C), 1 + rng.rand(500))
  }
  const fold = () => {
    let w = 0
    for (let a = 0; a < 50; a++) for (let r = 0; r < 8; r++) {
      const idx = a * 8 + r
      if (cellSpend[idx] > 0) w += (a + 1) * (r + 1) * (cellSpend[idx] % U32)
    }
    return w % U32
  }
  let ck = addCk(0, fold())
  {
    const rng = mkRng(0x0ad0003)
    for (let b = 0; b < B; b++) {
      for (let e = 0; e < 200; e++) {
        const roll = rng.rand(100)
        if (roll < 60) addClick(rng.rand(C), 1 + rng.rand(500))
        else {
          const c = rng.rand(C)
          const na = rng.rand(50), nr = rng.rand(8)
          const oldIdx = cellOf(c)
          cadv[c] = na; creg[c] = nr
          const newIdx = cellOf(c)
          if (newIdx !== oldIdx) {
            cellSpend[oldIdx] -= spendByCampaign[c]; cellCount[oldIdx] -= countByCampaign[c]
            cellSpend[newIdx] += spendByCampaign[c]; cellCount[newIdx] += countByCampaign[c]
          }
        }
      }
      if ((b + 1) % 10 === 0) ck = addCk(ck, fold())
    }
  }
  console.log(`REF b4 checksum=${ck}`)
}

function b5() {
  // B5 "sensor rollup": string sensor keys, per-sensor max+count via the
  // generic (non-incremental) reduce path; retractions of arbitrary readings.
  const S = 5000, R = 150000, B = 100
  const rsensor = new Uint16Array(R + B * 300)
  const rvalue = new Uint32Array(R + B * 300)
  const alive = new Uint8Array(R + B * 300)
  let count = 0
  const addReading = (s, v) => { rsensor[count] = s; rvalue[count] = v; alive[count] = 1; count++ }
  {
    const rng = mkRng(0x5e50001)
    for (let i = 0; i < R; i++) addReading(rng.rand(S), rng.rand(100000))
  }
  const fold = () => {
    const mx = new Float64Array(S).fill(-1)
    const n = new Float64Array(S)
    for (let i = 0; i < count; i++) if (alive[i]) {
      const s = rsensor[i]
      n[s] += 1
      if (rvalue[i] > mx[s]) mx[s] = rvalue[i]
    }
    let w = 0
    for (let s = 0; s < S; s++) if (n[s] > 0) w += mx[s] + n[s]
    return w % U32
  }
  let ck = addCk(0, fold())
  {
    const rng = mkRng(0x5e50002)
    for (let b = 0; b < B; b++) {
      for (let e = 0; e < 300; e++) {
        const roll = rng.rand(100)
        if (roll < 70) addReading(rng.rand(S), rng.rand(100000))
        else {
          const j = rng.rand(count)
          if (alive[j]) alive[j] = 0 // else no-op event
        }
      }
      if ((b + 1) % 10 === 0) ck = addCk(ck, fold())
    }
  }
  console.log(`REF b5 checksum=${ck}`)
}

const which = process.argv[2];
if (which === 'b1') b1();
else if (which === 'b2') b2();
else if (which === 'b3') b3();
else if (which === 'b4') b4();
else if (which === 'b5') b5();
else { b1(); b2(); b3(); }
