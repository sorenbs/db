import { describe, expect, it } from 'vitest'
import { GroupKeyCache, serializeValue } from '../src/utils.js'

describe(`GroupKeyCache`, () => {
  it(`matches serializeValue for single primitive-property keys`, () => {
    const cache = new GroupKeyCache()
    for (const key of [
      { region: 7 },
      { region: 7 }, // repeat: cached path
      { region: -0 },
      { region: 0 },
      { region: NaN },
      { region: `a"b\\c` },
      { region: `` },
      { region: true },
      { region: 1e21 },
    ]) {
      expect(cache.serialize(key)).toBe(serializeValue(key))
    }
  })

  it(`falls back for every non-eligible shape, matching serializeValue`, () => {
    const cache = new GroupKeyCache()
    const bigintKey = { id: 123n }
    const cases: Array<unknown> = [
      { a: 1, b: 2 },
      {},
      { nested: { x: 1 } },
      { list: [1, 2] },
      [1, 2],
      `plain`,
      42,
      null,
      { d: new Date(0) },
      bigintKey,
      Object.assign(Object.create({ inherited: 1 }), {}),
      { toJSON: () => `weird` },
    ]
    for (const key of cases) {
      expect(cache.serialize(key)).toBe(serializeValue(key))
    }
  })

  it(`stays correct when the extractor shape flips between property names`, () => {
    const cache = new GroupKeyCache()
    expect(cache.serialize({ a: 1 })).toBe(`{"a":1}`)
    expect(cache.serialize({ b: 1 })).toBe(`{"b":1}`)
    expect(cache.serialize({ a: 1 })).toBe(`{"a":1}`)
    expect(cache.serialize({ b: 2 })).toBe(`{"b":2}`)
  })

  it(`does not confuse an own-property key with a prototype-carried one`, () => {
    const cache = new GroupKeyCache()
    expect(cache.serialize({ x: 1 })).toBe(`{"x":1}`)
    const protoCarried = Object.create({ x: 1 })
    expect(cache.serialize(protoCarried)).toBe(serializeValue(protoCarried))
    expect(cache.serialize({ x: 1 })).toBe(`{"x":1}`)
  })

  it(`distinguishes numeric and string values of the same spelling`, () => {
    const cache = new GroupKeyCache()
    expect(cache.serialize({ k: 5 })).toBe(`{"k":5}`)
    expect(cache.serialize({ k: `5` })).toBe(`{"k":"5"}`)
    expect(cache.serialize({ k: 5 })).toBe(`{"k":5}`)
  })

  it(`does not memoize accessor-backed properties`, () => {
    const cache = new GroupKeyCache()
    let reads = 0
    const accessorKey = {}
    Object.defineProperty(accessorKey, `v`, {
      enumerable: true,
      get() {
        reads += 1
        return reads
      },
    })
    // Value diverges between reads; result must simply match plain
    // serialization of whatever JSON.stringify observes — and nothing may be
    // cached from it.
    cache.serialize(accessorKey)
    expect(cache.serialize({ v: 12345 })).toBe(`{"v":12345}`)
  })
})
