import { describe, expect, test, vi } from 'vitest'
import { D2 } from '../../src/d2.js'
import { MultiSet } from '../../src/multiset.js'
import { groupBy, max, sum } from '../../src/operators/groupBy.js'
import { innerJoin, leftJoin, map, output } from '../../src/operators/index.js'

type LeftSpec = {
  token: string
  quantity: number
}

type RightSpec = {
  token: string
  category: string
  price: number
}

type LeftRow = Readonly<LeftSpec>
type RightRow = Readonly<RightSpec>

type ProjectedRow = {
  category: string
  count: number
  value: number
}

type GroupRow = {
  category: string
  count: number
  value: number
}

type ScheduledChange<T> = [key: number, value: T, multiplicity: number]

type Tick = {
  left?: Array<ScheduledChange<LeftSpec>>
  right?: Array<ScheduledChange<RightSpec>>
}

type OutputEntry = [[string, GroupRow], number]
type OutputMessage = Array<OutputEntry>

function leftSpec(id: number): LeftSpec {
  return {
    token: `L${id}`,
    quantity: 1 + ((id * 7) % 9),
  }
}

function rightSpec(id: number): RightSpec {
  return {
    token: `R${id}`,
    category: `C${id % 5}`,
    price: 10 + ((id * 13) % 97),
  }
}

function makeRandom(seed: number): () => number {
  let state = seed >>> 0
  return () => {
    state ^= state << 13
    state ^= state >>> 17
    state ^= state << 5
    return state >>> 0
  }
}

function createSchedule(): Array<Tick> {
  const ticks: Array<Tick> = [
    {
      left: [
        [1, leftSpec(1), 1],
        [2, leftSpec(2), 1],
        [2, leftSpec(3), 1],
        [3, leftSpec(4), 1],
        [5, leftSpec(6), 2],
      ],
      right: [
        [1, rightSpec(1), 1],
        [2, rightSpec(2), 1],
        [3, rightSpec(3), 1],
        [3, rightSpec(4), 1],
        [4, rightSpec(5), 1],
        [5, rightSpec(6), 1],
      ],
    },
    {
      // Valid adjacent replacements on both sides of a single-value key, plus
      // replacement fallbacks with a multi-value opposite side.
      left: [
        [1, leftSpec(1), -1],
        [1, leftSpec(7), 1],
        [3, leftSpec(4), -1],
        [3, leftSpec(9), 1],
      ],
      right: [
        [1, rightSpec(1), -1],
        [1, rightSpec(7), 1],
        [2, rightSpec(2), -1],
        [2, rightSpec(8), 1],
      ],
    },
    {
      // Duplicate mass and a negative-only join exercise non-unit signed bags.
      left: [
        [5, leftSpec(6), -1],
        [6, leftSpec(10), -2],
      ],
      right: [[6, rightSpec(10), 1]],
    },
    {
      // With no prior left row, this replacement leaves a zero-count but
      // non-zero aggregate residual. No output row should exist yet.
      left: [
        [4, leftSpec(11), -1],
        [4, leftSpec(12), 1],
      ],
    },
    {
      // Cancelling the negative value turns the residual into the value of L12.
      left: [[4, leftSpec(11), 1]],
    },
  ]

  const random = makeRandom(0x5eedc0de)
  const multiplicities = [-2, -1, 0, 1, 2]

  for (let tick = 0; tick < 128; tick++) {
    const left: Array<ScheduledChange<LeftSpec>> = []
    const right: Array<ScheduledChange<RightSpec>> = []

    if (tick % 7 === 0) {
      const key = 1 + (random() % 8)
      const oldId = 1 + (random() % 28)
      const newId = 29 + (random() % 28)
      left.push([key, leftSpec(oldId), -1], [key, leftSpec(newId), 1])
    }

    if (tick % 11 === 0) {
      const key = 1 + (random() % 8)
      const oldId = 1 + (random() % 28)
      const newId = 29 + (random() % 28)
      right.push([key, rightSpec(oldId), -1], [key, rightSpec(newId), 1])
    }

    const leftChanges = 1 + (random() % 5)
    const rightChanges = 1 + (random() % 5)
    for (let index = 0; index < leftChanges; index++) {
      left.push([
        1 + (random() % 8),
        leftSpec(1 + (random() % 56)),
        multiplicities[random() % multiplicities.length]!,
      ])
    }
    for (let index = 0; index < rightChanges; index++) {
      right.push([
        1 + (random() % 8),
        rightSpec(1 + (random() % 56)),
        multiplicities[random() % multiplicities.length]!,
      ])
    }

    ticks.push({ left, right })
  }

  return ticks
}

function createFixture(sameCall: boolean) {
  const graph = new D2()
  const left = graph.newInput<[number, LeftRow]>()
  const right = graph.newInput<[number, RightRow]>()
  const messages: Array<MultiSet<[string, GroupRow]>> = []
  const leftRows = new Map<string, LeftRow>()
  const rightRows = new Map<string, RightRow>()

  const join = innerJoin(right)
  const projection = map(
    ([, [leftRow, rightRow]]): ProjectedRow => ({
      category: rightRow.category,
      count: 1,
      value: leftRow.quantity * rightRow.price,
    }),
  )
  const aggregation = groupBy(
    (row: ProjectedRow) => ({ category: row.category }),
    {
      count: sum((row: ProjectedRow) => row.count),
      value: sum((row: ProjectedRow) => row.value),
    },
  )
  const sink = output((message: MultiSet<[string, GroupRow]>) => {
    messages.push(message)
  })

  if (sameCall) {
    left.pipe(join, projection, aggregation, sink)
  } else {
    left.pipe(join).pipe(projection, aggregation, sink)
  }
  graph.finalize()

  const materializeLeft = (spec: LeftSpec): LeftRow => {
    let row = leftRows.get(spec.token)
    if (!row) {
      row = Object.freeze({ ...spec })
      leftRows.set(spec.token, row)
    }
    return row
  }

  const materializeRight = (spec: RightSpec): RightRow => {
    let row = rightRows.get(spec.token)
    if (!row) {
      row = Object.freeze({ ...spec })
      rightRows.set(spec.token, row)
    }
    return row
  }

  return {
    send(tick: Tick): Array<OutputMessage> {
      if (tick.left) {
        left.sendData(
          new MultiSet(
            tick.left.map(
              ([key, spec, multiplicity]) =>
                [[key, materializeLeft(spec)], multiplicity] as [
                  [number, LeftRow],
                  number,
                ],
            ),
          ),
        )
      }
      if (tick.right) {
        right.sendData(
          new MultiSet(
            tick.right.map(
              ([key, spec, multiplicity]) =>
                [[key, materializeRight(spec)], multiplicity] as [
                  [number, RightRow],
                  number,
                ],
            ),
          ),
        )
      }
      graph.run()
      return messages.splice(0).map((message) => message.getInner())
    },
  }
}

function applyOutput(
  view: Map<string, GroupRow>,
  messages: Array<OutputMessage>,
) {
  for (const message of messages) {
    for (const [[key, row], multiplicity] of message) {
      if (multiplicity < 0) view.delete(key)
      if (multiplicity > 0) view.set(key, row)
    }
  }
}

function snapshot(view: Map<string, GroupRow>) {
  return [...view.entries()].sort(([a], [b]) => a.localeCompare(b))
}

function applyScheduleToBag<T extends { token: string }>(
  bag: Map<string, { key: number; value: T; multiplicity: number }>,
  changes: Array<ScheduledChange<T>> | undefined,
) {
  for (const [key, value, multiplicity] of changes ?? []) {
    const bagKey = `${key}:${value.token}`
    const previous = bag.get(bagKey)?.multiplicity ?? 0
    const next = previous + multiplicity
    if (next === 0) {
      bag.delete(bagKey)
    } else {
      bag.set(bagKey, { key, value, multiplicity: next })
    }
  }
}

function expectedSnapshot(
  leftBag: Map<string, { key: number; value: LeftSpec; multiplicity: number }>,
  rightBag: Map<
    string,
    { key: number; value: RightSpec; multiplicity: number }
  >,
) {
  const groups = new Map<
    string,
    {
      category: string
      totalMultiplicity: number
      count: number
      value: number
    }
  >()

  for (const left of leftBag.values()) {
    for (const right of rightBag.values()) {
      if (left.key !== right.key) continue
      const multiplicity = left.multiplicity * right.multiplicity
      const group = groups.get(right.value.category) ?? {
        category: right.value.category,
        totalMultiplicity: 0,
        count: 0,
        value: 0,
      }
      group.totalMultiplicity += multiplicity
      group.count += multiplicity
      group.value += left.value.quantity * right.value.price * multiplicity
      groups.set(right.value.category, group)
    }
  }

  return [...groups.values()]
    .filter((group) => group.totalMultiplicity > 0)
    .map(
      (group) =>
        [
          JSON.stringify({ category: group.category }),
          {
            category: group.category,
            count: group.count,
            value: group.value,
          },
        ] as [string, GroupRow],
    )
    .sort(([a], [b]) => a.localeCompare(b))
}

function createReceiverFixture(sameCall: boolean) {
  const graph = new D2()
  const left = graph.newInput<[number, LeftRow]>()
  const right = graph.newInput<[number, RightRow]>()
  const receivers: Array<unknown> = []
  const join = innerJoin(right)
  const projection = map(function (
    this: unknown,
    [, [leftRow, rightRow]],
  ): ProjectedRow {
    receivers.push(this)
    return {
      category: rightRow.category,
      count: 1,
      value: leftRow.quantity * rightRow.price,
    }
  })
  const aggregation = groupBy(
    (row: ProjectedRow) => ({ category: row.category }),
    {
      count: sum((row: ProjectedRow) => row.count),
      value: sum((row: ProjectedRow) => row.value),
    },
  )

  if (sameCall) {
    left.pipe(
      join,
      projection,
      aggregation,
      output(() => {}),
    )
  } else {
    left.pipe(join).pipe(
      projection,
      aggregation,
      output(() => {}),
    )
  }
  graph.finalize()

  right.sendData(new MultiSet([[[1, Object.freeze(rightSpec(1))], 1]]))
  left.sendData(new MultiSet([[[1, Object.freeze(leftSpec(1))], 1]]))
  graph.run()
  return receivers
}

function createReentryFixture(sameCall: boolean) {
  const graph = new D2()
  const left = graph.newInput<[number, LeftRow]>()
  const right = graph.newInput<[number, RightRow]>()
  const oldRight = Object.freeze({ token: `old`, category: `A`, price: 10 })
  const newRight = Object.freeze({ token: `new`, category: `B`, price: 12 })
  const messages: Array<MultiSet<[string, GroupRow]>> = []
  let triggered = false

  const join = innerJoin(right)
  const projection = map(([, [leftRow, rightRow]]): ProjectedRow => {
    if (!triggered && rightRow === oldRight) {
      triggered = true
      right.sendData(
        new MultiSet([
          [[1, oldRight], -1],
          [[1, newRight], 1],
        ]),
      )
      graph.run()
    }
    return {
      category: rightRow.category,
      count: 1,
      value: leftRow.quantity * rightRow.price,
    }
  })
  const aggregation = groupBy(
    (row: ProjectedRow) => ({ category: row.category }),
    {
      count: sum((row: ProjectedRow) => row.count),
      value: sum((row: ProjectedRow) => row.value),
    },
  )
  const sink = output((message: MultiSet<[string, GroupRow]>) => {
    messages.push(message)
  })

  if (sameCall) {
    left.pipe(join, projection, aggregation, sink)
  } else {
    left.pipe(join).pipe(projection, aggregation, sink)
  }
  graph.finalize()

  right.sendData(new MultiSet([[[1, oldRight], 1]]))
  graph.run()
  left.sendData(
    new MultiSet([
      [[1, Object.freeze({ token: `one`, quantity: 2 })], 1],
      [[1, Object.freeze({ token: `two`, quantity: 3 })], 1],
    ]),
  )
  graph.run()
  return messages.map((message) => message.getInner())
}

function createThrowingFixture(sameCall: boolean) {
  const graph = new D2()
  const left = graph.newInput<[number, LeftRow]>()
  const right = graph.newInput<[number, RightRow]>()
  const oldRight = Object.freeze({ token: `old`, category: `A`, price: 10 })
  const newRight = Object.freeze({ token: `new`, category: `B`, price: 12 })
  const messages: Array<MultiSet<[string, GroupRow]>> = []
  let shouldThrow = true

  const join = innerJoin(right)
  const projection = map(([, [leftRow, rightRow]]): ProjectedRow => {
    if (shouldThrow) {
      shouldThrow = false
      throw new Error(`projection failed`)
    }
    return {
      category: rightRow.category,
      count: 1,
      value: leftRow.quantity * rightRow.price,
    }
  })
  const aggregation = groupBy(
    (row: ProjectedRow) => ({ category: row.category }),
    {
      count: sum((row: ProjectedRow) => row.count),
      value: sum((row: ProjectedRow) => row.value),
    },
  )
  const sink = output((message: MultiSet<[string, GroupRow]>) => {
    messages.push(message)
  })

  if (sameCall) {
    left.pipe(join, projection, aggregation, sink)
  } else {
    left.pipe(join).pipe(projection, aggregation, sink)
  }
  graph.finalize()

  right.sendData(new MultiSet([[[1, oldRight], 1]]))
  graph.run()
  left.sendData(
    new MultiSet([
      [[1, Object.freeze({ token: `one`, quantity: 2 })], 1],
      [[1, Object.freeze({ token: `two`, quantity: 3 })], 1],
    ]),
  )
  expect(() => graph.run()).toThrow(`projection failed`)

  right.sendData(
    new MultiSet([
      [[1, oldRight], -1],
      [[1, newRight], 1],
    ]),
  )
  graph.run()
  return messages.map((message) => message.getInner())
}

describe(`innerJoin-map-numeric groupBy fusion contract`, () => {
  test(`preserves anonymous public operator factory names`, () => {
    const graph = new D2()
    const right = graph.newInput<[number, number]>()

    expect({
      innerJoin: innerJoin(right).name,
      leftJoin: leftJoin(right).name,
      map: map((value: number) => value).name,
      numericGroupBy: groupBy(
        (row: ProjectedRow) => ({ category: row.category }),
        {
          count: sum((row: ProjectedRow) => row.count),
          value: sum((row: ProjectedRow) => row.value),
        },
      ).name,
      genericGroupBy: groupBy(
        (row: ProjectedRow) => ({ category: row.category }),
        {
          maximum: max((row: ProjectedRow) => row.value),
        },
      ).name,
    }).toEqual({
      innerJoin: ``,
      leftJoin: ``,
      map: ``,
      numericGroupBy: ``,
      genericGroupBy: ``,
    })
  })

  test(`activates only for an adjacent same-call operator triple`, () => {
    const addPipeline = (sameCall: boolean) => {
      const graph = new D2()
      const left = graph.newInput<[number, LeftRow]>()
      const right = graph.newInput<[number, RightRow]>()
      const addOperator = vi.spyOn(graph, `addOperator`)
      const join = innerJoin(right)
      const projection = map(
        ([, [leftRow, rightRow]]): ProjectedRow => ({
          category: rightRow.category,
          count: 1,
          value: leftRow.quantity * rightRow.price,
        }),
      )
      const aggregation = groupBy(
        (row: ProjectedRow) => ({ category: row.category }),
        {
          count: sum((row: ProjectedRow) => row.count),
          value: sum((row: ProjectedRow) => row.value),
        },
      )

      if (sameCall) {
        left.pipe(join, projection, aggregation)
      } else {
        left.pipe(join).pipe(projection, aggregation)
      }
      return addOperator
    }

    expect(addPipeline(true)).toHaveBeenCalledTimes(1)
    expect(addPipeline(false)).toHaveBeenCalledTimes(3)
  })

  test(`preserves project then key and aggregate callback phases`, () => {
    type ObservedRow = ProjectedRow & { token: string }

    const run = (sameCall: boolean) => {
      const graph = new D2()
      const left = graph.newInput<[number, LeftRow]>()
      const right = graph.newInput<[number, RightRow]>()
      const events: Array<string> = []
      const join = innerJoin(right)
      const projection = map(([, [leftRow, rightRow]]): ObservedRow => {
        events.push(`project:${leftRow.token}`)
        return {
          token: leftRow.token,
          category: rightRow.category,
          count: 1,
          value: leftRow.quantity * rightRow.price,
        }
      })
      const aggregation = groupBy(
        (row: ObservedRow) => {
          events.push(`key:${row.token}`)
          return { category: row.category }
        },
        {
          count: sum((row: ObservedRow) => {
            events.push(`count:${row.token}`)
            return row.count
          }),
          value: sum((row: ObservedRow) => {
            events.push(`value:${row.token}`)
            return row.value
          }),
        },
      )

      if (sameCall) {
        left.pipe(join, projection, aggregation)
      } else {
        left.pipe(join).pipe(projection, aggregation)
      }
      graph.finalize()

      right.sendData(new MultiSet([[[1, Object.freeze(rightSpec(1))], 1]]))
      graph.run()
      left.sendData(
        new MultiSet([
          [[1, Object.freeze({ token: `one`, quantity: 2 })], 1],
          [[1, Object.freeze({ token: `two`, quantity: 3 })], 1],
        ]),
      )
      graph.run()
      return events
    }

    const expected = [
      `project:one`,
      `project:two`,
      `key:one`,
      `count:one`,
      `value:one`,
      `key:two`,
      `count:two`,
      `value:two`,
    ]
    expect(run(true)).toEqual(run(false))
    expect(run(true)).toEqual(expected)
  })

  test(`matches split-pipe continuation after group callbacks throw`, () => {
    type ThrowStage = `key` | `count` | `value`

    const run = (sameCall: boolean, throwStage: ThrowStage) => {
      const graph = new D2()
      const left = graph.newInput<[number, LeftRow]>()
      const right = graph.newInput<[number, RightRow]>()
      const messages: Array<MultiSet<[string, GroupRow]>> = []
      const oldRight = Object.freeze({
        token: `old`,
        category: `A`,
        price: 10,
      })
      const newRight = Object.freeze({
        token: `new`,
        category: `B`,
        price: 12,
      })
      let shouldThrow = true
      const throwOnce = (stage: ThrowStage) => {
        if (shouldThrow && throwStage === stage) {
          shouldThrow = false
          throw new Error(`${stage} failed`)
        }
      }
      const join = innerJoin(right)
      const projection = map(
        ([, [leftRow, rightRow]]): ProjectedRow => ({
          category: rightRow.category,
          count: 1,
          value: leftRow.quantity * rightRow.price,
        }),
      )
      const aggregation = groupBy(
        (row: ProjectedRow) => {
          throwOnce(`key`)
          return { category: row.category }
        },
        {
          count: sum((row: ProjectedRow) => {
            throwOnce(`count`)
            return row.count
          }),
          value: sum((row: ProjectedRow) => {
            throwOnce(`value`)
            return row.value
          }),
        },
      )
      const sink = output((message: MultiSet<[string, GroupRow]>) => {
        messages.push(message)
      })

      if (sameCall) {
        left.pipe(join, projection, aggregation, sink)
      } else {
        left.pipe(join).pipe(projection, aggregation, sink)
      }
      graph.finalize()

      right.sendData(new MultiSet([[[1, oldRight], 1]]))
      graph.run()
      left.sendData(
        new MultiSet([
          [[1, Object.freeze({ token: `one`, quantity: 2 })], 1],
          [[1, Object.freeze({ token: `two`, quantity: 3 })], 1],
        ]),
      )
      expect(() => graph.run()).toThrow(`${throwStage} failed`)

      right.sendData(
        new MultiSet([
          [[1, oldRight], -1],
          [[1, newRight], 1],
        ]),
      )
      graph.run()
      return messages.map((message) => message.getInner())
    }

    for (const stage of [`key`, `count`, `value`] as const) {
      expect(run(true, stage), stage).toEqual(run(false, stage))
    }
  })

  test(`matches split-pipe behavior under deterministic signed-bag churn`, () => {
    const sameCall = createFixture(true)
    const splitPipe = createFixture(false)
    const sameCallView = new Map<string, GroupRow>()
    const splitPipeView = new Map<string, GroupRow>()
    const leftBag = new Map<
      string,
      { key: number; value: LeftSpec; multiplicity: number }
    >()
    const rightBag = new Map<
      string,
      { key: number; value: RightSpec; multiplicity: number }
    >()

    for (const [tickIndex, tick] of createSchedule().entries()) {
      const sameCallMessages = sameCall.send(tick)
      const splitPipeMessages = splitPipe.send(tick)
      expect(sameCallMessages, `tick ${tickIndex}`).toEqual(splitPipeMessages)
      applyOutput(sameCallView, sameCallMessages)
      applyOutput(splitPipeView, splitPipeMessages)
      applyScheduleToBag(leftBag, tick.left)
      applyScheduleToBag(rightBag, tick.right)
    }

    expect(snapshot(sameCallView)).toEqual(snapshot(splitPipeView))
    expect(snapshot(sameCallView)).toEqual(expectedSnapshot(leftBag, rightBag))
  })

  test(`calls the map projection with the same receiver as an unfused map`, () => {
    const sameCallReceivers = createReceiverFixture(true)
    const splitPipeReceivers = createReceiverFixture(false)
    expect(sameCallReceivers).toEqual(splitPipeReceivers)
    expect(sameCallReceivers).toEqual([undefined])
  })

  test(`matches split-pipe behavior when a projection reenters the graph`, () => {
    const sameCallMessages = createReentryFixture(true)
    const splitPipeMessages = createReentryFixture(false)
    expect(sameCallMessages).toEqual(splitPipeMessages)
    expect(sameCallMessages).toEqual([
      [[[`{"category":"B"}`, { category: `B`, count: 2, value: 60 }], 1]],
    ])
  })

  test(`matches split-pipe state after a projection throws`, () => {
    const sameCallMessages = createThrowingFixture(true)
    const splitPipeMessages = createThrowingFixture(false)
    expect(sameCallMessages).toEqual(splitPipeMessages)
    expect(sameCallMessages).toEqual([
      [[[`{"category":"B"}`, { category: `B`, count: 2, value: 60 }], 1]],
    ])
  })
})
