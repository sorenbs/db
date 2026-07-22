import { GroupKeyCache } from '../utils.js'
import {
  BinaryOperator,
  DifferenceStreamWriter,
  UnaryOperator,
} from '../graph.js'
import { StreamBuilder } from '../d2.js'
import { MultiSet } from '../multiset.js'
import { Index } from '../indexes.js'
import { annotatePipelineOperator } from '../pipelineMetadata.js'
import { NumericArrayGroupByOperator } from './numericArrayGroupBy.js'
import { map } from './map.js'
import { reduce } from './reduce.js'
import type { DifferenceStreamReader } from '../graph.js'
import type { IStreamBuilder, KeyValue } from '../types.js'

export type GroupKey = Record<string, unknown>

type IncrementalAggregate<V> = {
  initial: () => V
  add: (current: V, value: V, multiplicity: number) => V
  isZero: (value: V) => boolean
}

type BasicAggregateFunction<T, R, V = unknown> = {
  preMap: (data: T) => V
  reduce: (values: Array<[V, number]>) => V
  postMap?: (result: V) => R
  incremental?: IncrementalAggregate<V>
}

type PipedAggregateFunction<T, R> = {
  pipe: (stream: IStreamBuilder<T>) => IStreamBuilder<KeyValue<string, R>>
}

type AggregateFunction<T, R, V = unknown> =
  | BasicAggregateFunction<T, R, V>
  | PipedAggregateFunction<T, R>

type NumericAggregateRegistration = {
  preMap: object
  initial: object
  add: object
  isZero: object
}

const numericAggregateRegistrations = new WeakMap<
  object,
  NumericAggregateRegistration
>()

function registerNumericAggregate<T>(
  aggregate: BasicAggregateFunction<T, number, number>,
): BasicAggregateFunction<T, number, number> {
  const incremental = aggregate.incremental!
  numericAggregateRegistrations.set(aggregate, {
    preMap: aggregate.preMap,
    initial: incremental.initial,
    add: incremental.add,
    isZero: incremental.isZero,
  })
  return aggregate
}

function isRegisteredNumericAggregate<T>(
  aggregate: BasicAggregateFunction<T, unknown, unknown>,
): boolean {
  const registration = numericAggregateRegistrations.get(aggregate)
  const incremental = aggregate.incremental
  return (
    registration !== undefined &&
    incremental !== undefined &&
    aggregate.preMap === registration.preMap &&
    incremental.initial === registration.initial &&
    incremental.add === registration.add &&
    incremental.isZero === registration.isZero
  )
}

type ExtractAggregateReturnType<T, A> =
  A extends AggregateFunction<T, infer R, any> ? R : never

type AggregatesReturnType<T, A> = {
  [K in keyof A]: ExtractAggregateReturnType<T, A[K]>
}

function isPipedAggregateFunction<T, R>(
  aggregate: AggregateFunction<T, R>,
): aggregate is PipedAggregateFunction<T, R> {
  return `pipe` in aggregate
}

export type IncrementalAggregateStep<T> = {
  name: string
  preMap: (data: T) => unknown
  initial: () => unknown
  add: (current: unknown, value: unknown, multiplicity: number) => unknown
  isZero: (value: unknown) => boolean
  postMap?: (value: unknown) => unknown
  numeric: boolean
}

type IncrementalGroupState<K, R> = {
  keyString: string
  key: K
  totalMultiplicity: number
  aggregateValues: Array<unknown>
  output: R | undefined
  touched: boolean
}

type NumericPairGroupState<K, R> = {
  keyString: string
  key: K
  totalMultiplicity: number
  value0: number
  value1: number
  output: R | undefined
  touched: boolean
}

/**
 * Fuses an adjacent inner join, projection, and numeric-pair groupBy while
 * preserving the three unfused execution phases. Parallel buffers avoid the
 * per-record MultiSet entry allocations and intermediate stream queues.
 */
class JoinMapNumericPairGroupByOperator<
  KJoin,
  V1,
  V2,
  T,
  K extends GroupKey,
  R extends GroupKey,
> extends BinaryOperator<any> {
  #indexA = new Index<KJoin, V1>({ trackConsolidated: false })
  #indexB = new Index<KJoin, V2>({ trackConsolidated: false })
  #project: (value: [KJoin, [V1, V2]]) => T
  #keyExtractor: (data: T) => K
  readonly #keyCache = new GroupKeyCache()
  #name0: string
  #name1: string
  #preMap0: (data: T) => unknown
  #preMap1: (data: T) => unknown
  #states = new Map<string, NumericPairGroupState<K, R>>()
  readonly #touchedScratch: Array<NumericPairGroupState<K, R>> = []

  constructor(
    id: number,
    inputA: DifferenceStreamReader<[KJoin, V1]>,
    inputB: DifferenceStreamReader<[KJoin, V2]>,
    output: DifferenceStreamWriter<KeyValue<string, R>>,
    project: (value: [KJoin, [V1, V2]]) => T,
    keyExtractor: (data: T) => K,
    aggregate0: IncrementalAggregateStep<T>,
    aggregate1: IncrementalAggregateStep<T>,
  ) {
    super(id, inputA, inputB, output)
    this.#project = project
    this.#keyExtractor = keyExtractor
    this.#name0 = aggregate0.name
    this.#name1 = aggregate1.name
    this.#preMap0 = aggregate0.preMap
    this.#preMap1 = aggregate1.preMap
  }

  run(): void {
    const messagesA = this.inputAMessages() as Array<MultiSet<[KJoin, V1]>>
    const messagesB = this.inputBMessages() as Array<MultiSet<[KJoin, V2]>>

    // Phase 1: produce the join deltas and commit both indexes before invoking
    // any user projection, matching JoinOperator followed by MapOperator.
    const joinedKeys: Array<KJoin> = []
    const joinedValuesA: Array<V1> = []
    const joinedValuesB: Array<V2> = []
    const multiplicities: Array<number> = []

    for (const message of messagesA) {
      const changes = message.getInner()
      for (let index = 0; index < changes.length; index++) {
        const [[key, valueA], multiplicityA] = changes[index]!
        if (multiplicityA === 0) continue

        const next = changes[index + 1]
        if (multiplicityA === -1 && next?.[1] === 1 && next[0][0] === key) {
          const newValueA = next[0][1]
          const singleB = this.#indexB.getSingleValue(key)
          if (singleB !== null) {
            if (singleB !== undefined) {
              const [valueB, multiplicityB] = singleB
              joinedKeys.push(key, key)
              joinedValuesA.push(valueA, newValueA)
              joinedValuesB.push(valueB, valueB)
              multiplicities.push(-multiplicityB, multiplicityB)
            }
            if (!this.#indexA.replaceSingleValue(key, valueA, newValueA)) {
              this.#indexA.addValue(key, [valueA, -1])
              this.#indexA.addValue(key, [newValueA, 1])
            }
            index++
            continue
          }

          const singleA = this.#indexA.getSingleValue(key)
          if (
            singleA !== null &&
            singleA !== undefined &&
            singleA[0] === valueA &&
            singleA[1] === 1
          ) {
            // Materialize the opposite bucket once and replay it for the
            // retract and re-add passes (block-local scratch only).
            const bucketB: Array<[V2, number]> = []
            for (const entry of this.#indexB.getValueIterable(key)) {
              bucketB.push(entry)
            }
            for (let bi = 0; bi < bucketB.length; bi++) {
              const entry = bucketB[bi]!
              joinedKeys.push(key)
              joinedValuesA.push(valueA)
              joinedValuesB.push(entry[0])
              multiplicities.push(-entry[1])
            }
            for (let bi = 0; bi < bucketB.length; bi++) {
              const entry = bucketB[bi]!
              joinedKeys.push(key)
              joinedValuesA.push(newValueA)
              joinedValuesB.push(entry[0])
              multiplicities.push(entry[1])
            }
            this.#indexA.replaceSingleValue(key, valueA, newValueA)
            index++
            continue
          }
        }

        this.#indexB.forEachValue(key, (entryB) => {
          joinedKeys.push(key)
          joinedValuesA.push(valueA)
          joinedValuesB.push(entryB[0])
          multiplicities.push(multiplicityA * entryB[1])
        })
        this.#indexA.addValue(key, [valueA, multiplicityA])
      }
    }

    for (const message of messagesB) {
      const changes = message.getInner()
      for (let index = 0; index < changes.length; index++) {
        const [[key, valueB], multiplicityB] = changes[index]!
        if (multiplicityB === 0) continue

        const next = changes[index + 1]
        if (multiplicityB === -1 && next?.[1] === 1 && next[0][0] === key) {
          const newValueB = next[0][1]
          const singleA = this.#indexA.getSingleValue(key)
          if (singleA !== null) {
            if (singleA !== undefined) {
              const [valueA, multiplicityA] = singleA
              joinedKeys.push(key, key)
              joinedValuesA.push(valueA, valueA)
              joinedValuesB.push(valueB, newValueB)
              multiplicities.push(-multiplicityA, multiplicityA)
            }
            if (!this.#indexB.replaceSingleValue(key, valueB, newValueB)) {
              this.#indexB.addValue(key, [valueB, -1])
              this.#indexB.addValue(key, [newValueB, 1])
            }
            index++
            continue
          }

          const singleB = this.#indexB.getSingleValue(key)
          if (
            singleB !== null &&
            singleB !== undefined &&
            singleB[0] === valueB &&
            singleB[1] === 1
          ) {
            for (const [valueA, multiplicityA] of this.#indexA.getValueIterable(
              key,
            )) {
              joinedKeys.push(key)
              joinedValuesA.push(valueA)
              joinedValuesB.push(valueB)
              multiplicities.push(-multiplicityA)
            }
            for (const [valueA, multiplicityA] of this.#indexA.getValueIterable(
              key,
            )) {
              joinedKeys.push(key)
              joinedValuesA.push(valueA)
              joinedValuesB.push(newValueB)
              multiplicities.push(multiplicityA)
            }
            this.#indexB.replaceSingleValue(key, valueB, newValueB)
            index++
            continue
          }
        }

        this.#indexA.forEachValue(key, (entryA) => {
          joinedKeys.push(key)
          joinedValuesA.push(entryA[0])
          joinedValuesB.push(valueB)
          multiplicities.push(entryA[1] * multiplicityB)
        })
        this.#indexB.addValue(key, [valueB, multiplicityB])
      }
    }

    messagesA.length = 0
    messagesB.length = 0

    // Phase 2: invoke the map callback unbound, in joined-result order, and
    // finish every projection before any grouping callback or state update.
    const projectedValues = new Array<T>(joinedKeys.length)
    const project = this.#project
    for (let index = 0; index < joinedKeys.length; index++) {
      projectedValues[index] = project([
        joinedKeys[index]!,
        [joinedValuesA[index]!, joinedValuesB[index]!],
      ])
    }

    // The unfused Map stage releases its drained join MultiSet before GroupBy.
    joinedKeys.length = 0
    joinedValuesA.length = 0
    joinedValuesB.length = 0

    // Phase 3: keep statement order identical to NumericPairGroupByOperator,
    // including callback, partial-update, exception, and re-entry behavior.
    const touchedStates = this.#touchedScratch
    // Self-heal if a prior run aborted mid-flush (exception in a user
    // callback): stale entries must not leak into this run.
    touchedStates.length = 0

    for (let index = 0; index < projectedValues.length; index++) {
      const data = projectedValues[index]!
      const multiplicity = multiplicities[index]!
      const key = this.#keyExtractor(data)
      const keyString = this.#keyCache.serialize(key)
      let state = this.#states.get(keyString)

      if (!state) {
        state = {
          keyString,
          key,
          totalMultiplicity: 0,
          value0: 0,
          value1: 0,
          output: undefined,
          touched: false,
        }
        this.#states.set(keyString, state)
      }

      state.totalMultiplicity += multiplicity
      state.value0 += (this.#preMap0(data) as number) * multiplicity
      state.value1 += (this.#preMap1(data) as number) * multiplicity
      if (!state.touched) {
        state.touched = true
        touchedStates.push(state)
      }
    }

    projectedValues.length = 0
    multiplicities.length = 0

    const result: Array<[[string, R], number]> = []
    const name0 = this.#name0
    const name1 = this.#name1
    for (const state of touchedStates) {
      state.touched = false

      if (state.output) {
        result.push([[state.keyString, state.output], -1])
      }

      if (state.totalMultiplicity > 0) {
        const nextOutput: Record<string, unknown> = {}
        Object.assign(nextOutput, state.key)
        nextOutput[name0] = state.value0
        nextOutput[name1] = state.value1
        state.output = nextOutput as R
        result.push([[state.keyString, state.output], 1])
      } else {
        state.output = undefined
      }

      if (
        state.totalMultiplicity === 0 &&
        state.value0 === 0 &&
        state.value1 === 0
      ) {
        this.#states.delete(state.keyString)
      }
    }

    touchedStates.length = 0

    if (result.length > 0) {
      this.output.sendData(new MultiSet(result))
    }
  }
}

/**
 * A monomorphic fast path for the common two-numeric-aggregate case. Keeping
 * the values directly on the state avoids the aggregate array, descriptor
 * loop, and generic add calls in the hot delta loop.
 */
class NumericPairGroupByOperator<
  T,
  K extends GroupKey,
  R extends GroupKey,
> extends UnaryOperator<T, KeyValue<string, R>> {
  #keyExtractor: (data: T) => K
  readonly #keyCache = new GroupKeyCache()
  #name0: string
  #name1: string
  #preMap0: (data: T) => unknown
  #preMap1: (data: T) => unknown
  #states = new Map<string, NumericPairGroupState<K, R>>()
  readonly #touchedScratch: Array<NumericPairGroupState<K, R>> = []

  constructor(
    id: number,
    input: DifferenceStreamReader<T>,
    output: DifferenceStreamWriter<KeyValue<string, R>>,
    keyExtractor: (data: T) => K,
    aggregate0: IncrementalAggregateStep<T>,
    aggregate1: IncrementalAggregateStep<T>,
  ) {
    super(id, input, output)
    this.#keyExtractor = keyExtractor
    this.#name0 = aggregate0.name
    this.#name1 = aggregate1.name
    this.#preMap0 = aggregate0.preMap
    this.#preMap1 = aggregate1.preMap
  }

  run(): void {
    const touchedStates = this.#touchedScratch
    // Self-heal if a prior run aborted mid-flush (exception in a user
    // callback): stale entries must not leak into this run.
    touchedStates.length = 0

    for (const message of this.inputMessages()) {
      for (const [data, multiplicity] of message.getInner()) {
        const key = this.#keyExtractor(data)
        const keyString = this.#keyCache.serialize(key)
        let state = this.#states.get(keyString)

        if (!state) {
          state = {
            keyString,
            key,
            totalMultiplicity: 0,
            value0: 0,
            value1: 0,
            output: undefined,
            touched: false,
          }
          this.#states.set(keyString, state)
        }

        state.totalMultiplicity += multiplicity
        state.value0 += (this.#preMap0(data) as number) * multiplicity
        state.value1 += (this.#preMap1(data) as number) * multiplicity
        if (!state.touched) {
          state.touched = true
          touchedStates.push(state)
        }
      }
    }

    const result: Array<[[string, R], number]> = []
    const name0 = this.#name0
    const name1 = this.#name1
    for (const state of touchedStates) {
      state.touched = false

      if (state.output) {
        result.push([[state.keyString, state.output], -1])
      }

      if (state.totalMultiplicity > 0) {
        const nextOutput: Record<string, unknown> = {}
        Object.assign(nextOutput, state.key)
        nextOutput[name0] = state.value0
        nextOutput[name1] = state.value1
        state.output = nextOutput as R
        result.push([[state.keyString, state.output], 1])
      } else {
        state.output = undefined
      }

      if (
        state.totalMultiplicity === 0 &&
        state.value0 === 0 &&
        state.value1 === 0
      ) {
        this.#states.delete(state.keyString)
      }
    }

    touchedStates.length = 0

    if (result.length > 0) {
      this.output.sendData(new MultiSet(result))
    }
  }
}

/**
 * Maintains algebraic aggregates directly from signed input deltas. Unlike the
 * generic reduce path, this does not retain or rescan every row in a group.
 */
class IncrementalGroupByOperator<
  T,
  K extends GroupKey,
  R extends GroupKey,
> extends UnaryOperator<T, KeyValue<string, R>> {
  #keyExtractor: (data: T) => K
  readonly #keyCache = new GroupKeyCache()
  #aggregates: Array<IncrementalAggregateStep<T>>
  #states = new Map<string, IncrementalGroupState<K, R>>()

  constructor(
    id: number,
    input: DifferenceStreamReader<T>,
    output: DifferenceStreamWriter<KeyValue<string, R>>,
    keyExtractor: (data: T) => K,
    aggregates: Array<IncrementalAggregateStep<T>>,
  ) {
    super(id, input, output)
    this.#keyExtractor = keyExtractor
    this.#aggregates = aggregates
  }

  run(): void {
    const aggregates = this.#aggregates
    const touchedStates: Array<IncrementalGroupState<K, R>> = []

    for (const message of this.inputMessages()) {
      for (const [data, multiplicity] of message.getInner()) {
        const key = this.#keyExtractor(data)
        const keyString = this.#keyCache.serialize(key)
        let state = this.#states.get(keyString)

        if (!state) {
          const aggregateValues = new Array<unknown>(aggregates.length)
          for (let index = 0; index < aggregates.length; index++) {
            aggregateValues[index] = aggregates[index]!.initial()
          }
          state = {
            keyString,
            key,
            totalMultiplicity: 0,
            aggregateValues,
            output: undefined,
            touched: false,
          }
          this.#states.set(keyString, state)
        }

        state.totalMultiplicity += multiplicity
        const aggregateValues = state.aggregateValues
        for (let index = 0; index < aggregates.length; index++) {
          const aggregate = aggregates[index]!
          const value = aggregate.preMap(data)
          aggregateValues[index] = aggregate.add(
            aggregateValues[index],
            value,
            multiplicity,
          )
        }
        if (!state.touched) {
          state.touched = true
          touchedStates.push(state)
        }
      }
    }

    const result: Array<[[string, R], number]> = []
    for (const state of touchedStates) {
      state.touched = false

      if (state.output) {
        result.push([[state.keyString, state.output], -1])
      }

      if (state.totalMultiplicity > 0) {
        const nextOutput = this.#createOutput(state)
        state.output = nextOutput
        result.push([[state.keyString, nextOutput], 1])
      } else {
        state.output = undefined
      }

      if (state.totalMultiplicity === 0) {
        let allAggregatesAreZero = true
        for (let index = 0; index < aggregates.length; index++) {
          if (!aggregates[index]!.isZero(state.aggregateValues[index])) {
            allAggregatesAreZero = false
            break
          }
        }
        if (allAggregatesAreZero) {
          this.#states.delete(state.keyString)
        }
      }
    }

    touchedStates.length = 0

    if (result.length > 0) {
      this.output.sendData(new MultiSet(result))
    }
  }

  #createOutput(state: IncrementalGroupState<K, R>): R {
    const result: Record<string, unknown> = {}
    Object.assign(result, state.key)

    const aggregates = this.#aggregates
    for (let index = 0; index < aggregates.length; index++) {
      const aggregate = aggregates[index]!
      const value = state.aggregateValues[index]
      result[aggregate.name] = aggregate.postMap
        ? aggregate.postMap(value)
        : value
    }

    return result as R
  }
}

/**
 * Groups data by key and applies multiple aggregate operations
 * @param keyExtractor Function to extract grouping key from data
 * @param aggregates Object mapping aggregate names to aggregate functions
 */
export function groupBy<
  T,
  K extends GroupKey,
  A extends Record<string, AggregateFunction<T, any, any>>,
>(keyExtractor: (data: T) => K, aggregates: A = {} as A) {
  type ResultType = K & AggregatesReturnType<T, A>

  const basicAggregates = Object.fromEntries(
    Object.entries(aggregates).filter(
      ([_, aggregate]) => !isPipedAggregateFunction(aggregate),
    ),
  ) as Record<string, BasicAggregateFunction<T, any, any>>

  const basicAggregateEntries = Object.entries(basicAggregates)
  const canUseIncrementalPath =
    basicAggregateEntries.length > 0 &&
    basicAggregateEntries.every(
      ([_, aggregate]) => aggregate.incremental !== undefined,
    )

  const incrementalAggregates: Array<IncrementalAggregateStep<T>> =
    canUseIncrementalPath
      ? basicAggregateEntries.map(([name, aggregate]) => ({
          name,
          preMap: aggregate.preMap,
          initial: aggregate.incremental!.initial,
          add: aggregate.incremental!.add,
          isZero: aggregate.incremental!.isZero,
          postMap: aggregate.postMap,
          numeric: isRegisteredNumericAggregate(aggregate),
        }))
      : []

  const canUseNumericPairPath =
    incrementalAggregates.length === 2 &&
    incrementalAggregates[0]!.numeric &&
    incrementalAggregates[1]!.numeric &&
    incrementalAggregates[0]!.postMap === undefined &&
    incrementalAggregates[1]!.postMap === undefined

  const canUseNumericArrayPath =
    incrementalAggregates.length > 2 &&
    incrementalAggregates.every(
      (aggregate) => aggregate.numeric && aggregate.postMap === undefined,
    )

  // @ts-expect-error - TODO: we don't use this yet, but we will
  // eslint-disable-next-line @typescript-eslint/no-unused-vars
  const pipedAggregates = Object.fromEntries(
    Object.entries(aggregates).filter(([_, aggregate]) =>
      isPipedAggregateFunction(aggregate),
    ),
  ) as Record<string, PipedAggregateFunction<T, any>>

  return annotatePipelineOperator(
    (
      stream: IStreamBuilder<T>,
    ): IStreamBuilder<KeyValue<string, ResultType>> => {
      if (canUseIncrementalPath) {
        const output = new StreamBuilder<KeyValue<string, ResultType>>(
          stream.graph,
          new DifferenceStreamWriter<KeyValue<string, ResultType>>(),
        )
        const operator = canUseNumericPairPath
          ? new NumericPairGroupByOperator<T, K, ResultType>(
              stream.graph.getNextOperatorId(),
              stream.connectReader(),
              output.writer,
              keyExtractor,
              incrementalAggregates[0]!,
              incrementalAggregates[1]!,
            )
          : canUseNumericArrayPath
            ? new NumericArrayGroupByOperator<T, K, ResultType>(
                stream.graph.getNextOperatorId(),
                stream.connectReader(),
                output.writer,
                keyExtractor,
                incrementalAggregates,
              )
            : new IncrementalGroupByOperator<T, K, ResultType>(
                stream.graph.getNextOperatorId(),
                stream.connectReader(),
                output.writer,
                keyExtractor,
                incrementalAggregates,
              )
        stream.graph.addOperator(operator)
        return output
      }

      // Special key to store the original key object
      const KEY_SENTINEL = `__original_key__`

      const fallbackKeyCache = new GroupKeyCache()

      // First map to extract keys and pre-aggregate values
      const withKeysAndValues = stream.pipe(
        map((data) => {
          const key = keyExtractor(data)
          const keyString = fallbackKeyCache.serialize(key)

          // Create values object with pre-aggregated values
          const values: Record<string, unknown> = {}

          // Store the original key object
          values[KEY_SENTINEL] = key

          // Add pre-aggregated values
          for (const [name, aggregate] of Object.entries(basicAggregates)) {
            values[name] = aggregate.preMap(data)
          }

          return [keyString, values] as KeyValue<
            string,
            Record<string, unknown>
          >
        }),
      )

      // Then reduce to compute aggregates
      const reduced = withKeysAndValues.pipe(
        reduce((values) => {
          // Calculate total multiplicity to check if the group should exist
          let totalMultiplicity = 0
          for (const [_, multiplicity] of values) {
            totalMultiplicity += multiplicity
          }

          // If total multiplicity is 0 or negative, the group should be removed completely
          if (totalMultiplicity <= 0) {
            return []
          }

          const result: Record<string, unknown> = {}

          // Get the original key from first value in group
          const originalKey = values[0]?.[0]?.[KEY_SENTINEL]
          result[KEY_SENTINEL] = originalKey

          // Apply each aggregate function
          for (const [name, aggregate] of Object.entries(basicAggregates)) {
            const preValues = values.map(
              ([v, m]) => [v[name], m] as [any, number],
            )
            result[name] = aggregate.reduce(preValues)
          }

          return [[result, 1]]
        }),
      )

      // Finally map to extract the key and include all values
      return reduced.pipe(
        map(([keyString, values]) => {
          // Extract the original key
          const key = values[KEY_SENTINEL] as K

          // Create intermediate result with key values and aggregate results
          const result: Record<string, unknown> = {}

          // Add key properties to result
          Object.assign(result, key)

          // Apply postMap if provided
          for (const [name, aggregate] of Object.entries(basicAggregates)) {
            if (aggregate.postMap) {
              result[name] = aggregate.postMap(values[name])
            } else {
              result[name] = values[name]
            }
          }

          // Return with the string key instead of the object
          return [keyString, result] as KeyValue<string, ResultType>
        }),
      )
    },
    canUseNumericPairPath
      ? {
          kind: `numericPairGroupBy`,
          fuseInnerJoinMap: (stream, other, project) => {
            if (stream.graph !== other.graph) {
              throw new Error(`Cannot join streams from different graphs`)
            }
            const output = new StreamBuilder<KeyValue<string, ResultType>>(
              stream.graph,
              new DifferenceStreamWriter<KeyValue<string, ResultType>>(),
            )
            // Preserve the public operator-ID sequence of join, map, then groupBy.
            const joinOperatorId = stream.graph.getNextOperatorId()
            stream.graph.getNextOperatorId()
            stream.graph.getNextOperatorId()
            const fused = new JoinMapNumericPairGroupByOperator<
              any,
              any,
              any,
              T,
              K,
              ResultType
            >(
              joinOperatorId,
              stream.connectReader(),
              other.connectReader(),
              output.writer,
              project,
              keyExtractor,
              incrementalAggregates[0]!,
              incrementalAggregates[1]!,
            )
            stream.graph.addOperator(fused)
            return output
          },
        }
      : undefined,
  )
}

/**
 * Creates a sum aggregate function
 */
export function sum<T>(
  valueExtractor: (value: T) => number = (v) => v as unknown as number,
): AggregateFunction<T, number, number> {
  return registerNumericAggregate({
    preMap: (data: T) => valueExtractor(data),
    reduce: (values: Array<[number, number]>) => {
      let total = 0
      for (const [value, multiplicity] of values) {
        total += value * multiplicity
      }
      return total
    },
    incremental: {
      initial: () => 0,
      add: (current, value, multiplicity) => current + value * multiplicity,
      isZero: (value) => value === 0,
    },
  })
}

/**
 * Creates a count aggregate function
 */
export function count<T>(
  valueExtractor: (value: T) => any = (v) => v,
): AggregateFunction<T, number, number> {
  return registerNumericAggregate({
    // Count only not-null values (the `== null` comparison gives true for both null and undefined)
    preMap: (data: T) => (valueExtractor(data) == null ? 0 : 1),
    reduce: (values: Array<[number, number]>) => {
      let totalCount = 0
      for (const [nullMultiplier, multiplicity] of values) {
        totalCount += nullMultiplier * multiplicity
      }
      return totalCount
    },
    incremental: {
      initial: () => 0,
      add: (current, value, multiplicity) => current + value * multiplicity,
      isZero: (value) => value === 0,
    },
  })
}

/**
 * Creates an average aggregate function
 */
export function avg<T>(
  valueExtractor: (value: T) => number = (v) => v as unknown as number,
): AggregateFunction<T, number, { sum: number; count: number }> {
  return {
    preMap: (data: T) => ({
      sum: valueExtractor(data),
      count: 0,
    }),
    reduce: (values: Array<[{ sum: number; count: number }, number]>) => {
      let totalSum = 0
      let totalCount = 0
      for (const [value, multiplicity] of values) {
        totalSum += value.sum * multiplicity
        totalCount += multiplicity
      }
      return {
        sum: totalSum,
        count: totalCount,
      }
    },
    postMap: (result: { sum: number; count: number }) => {
      return result.sum / result.count
    },
    incremental: {
      initial: () => ({ sum: 0, count: 0 }),
      add: (current, value, multiplicity) => ({
        sum: current.sum + value.sum * multiplicity,
        count: current.count + multiplicity,
      }),
      isZero: (value) => value.sum === 0 && value.count === 0,
    },
  }
}

type CanMinMax = number | Date | bigint | string

/**
 * Creates a min aggregate function that computes the minimum value in a group
 * @param valueExtractor Function to extract a comparable value from each data entry
 */
export function min<T extends CanMinMax>(): AggregateFunction<
  T,
  T | undefined,
  T | undefined
>
export function min<T, V extends CanMinMax>(
  valueExtractor: (value: T) => V,
): AggregateFunction<T, V | undefined, V | undefined>
export function min<T, V extends CanMinMax>(
  valueExtractor?: (value: T) => V,
): AggregateFunction<T, V | undefined, V | undefined> {
  const extractor = valueExtractor ?? ((v: T) => v as unknown as V)
  return {
    preMap: (data: T) => extractor(data),
    reduce: (values) => {
      let minValue: V | undefined
      for (const [value, _multiplicity] of values) {
        if (!minValue || (value && value < minValue)) {
          minValue = value
        }
      }
      return minValue
    },
  }
}

/**
 * Creates a max aggregate function that computes the maximum value in a group
 * @param valueExtractor Function to extract a comparable value from each data entry
 */
export function max<T extends CanMinMax>(): AggregateFunction<
  T,
  T | undefined,
  T | undefined
>
export function max<T, V extends CanMinMax>(
  valueExtractor: (value: T) => V,
): AggregateFunction<T, V | undefined, V | undefined>
export function max<T, V extends CanMinMax>(
  valueExtractor?: (value: T) => V,
): AggregateFunction<T, V | undefined, V | undefined> {
  const extractor = valueExtractor ?? ((v: T) => v as unknown as V)
  return {
    preMap: (data: T) => extractor(data),
    reduce: (values) => {
      let maxValue: V | undefined
      for (const [value, _multiplicity] of values) {
        if (!maxValue || (value && value > maxValue)) {
          maxValue = value
        }
      }
      return maxValue
    },
  }
}

/**
 * Creates a median aggregate function that computes the middle value in a sorted group
 * If there's an even number of values, returns the average of the two middle values
 * @param valueExtractor Function to extract a numeric value from each data entry
 */
export function median<T>(
  valueExtractor: (value: T) => number = (v) => v as unknown as number,
): AggregateFunction<T, number, Array<number>> {
  return {
    preMap: (data: T) => [valueExtractor(data)],
    reduce: (values: Array<[Array<number>, number]>) => {
      // Flatten all values, taking multiplicity into account
      const allValues: Array<number> = []
      for (const [valueArray, multiplicity] of values) {
        for (const value of valueArray) {
          // Add each value multiple times based on multiplicity
          for (let i = 0; i < multiplicity; i++) {
            allValues.push(value)
          }
        }
      }

      // Return empty array if no values
      if (allValues.length === 0) {
        return []
      }

      // Sort values
      allValues.sort((a, b) => a - b)

      return allValues
    },
    postMap: (result: Array<number>) => {
      if (result.length === 0) return 0

      const mid = Math.floor(result.length / 2)

      // If even number of values, average the two middle values
      if (result.length % 2 === 0) {
        return (result[mid - 1]! + result[mid]!) / 2
      }

      // If odd number of values, return the middle value
      return result[mid]!
    },
  }
}

/**
 * Creates a mode aggregate function that computes the most frequent value in a group
 * If multiple values have the same highest frequency, returns the first one encountered
 * @param valueExtractor Function to extract a value from each data entry
 */
export function mode<T>(
  valueExtractor: (value: T) => number = (v) => v as unknown as number,
): AggregateFunction<T, number, Map<number, number>> {
  return {
    preMap: (data: T) => {
      const value = valueExtractor(data)
      const frequencyMap = new Map<number, number>()
      frequencyMap.set(value, 1)
      return frequencyMap
    },
    reduce: (values: Array<[Map<number, number>, number]>) => {
      // Combine all frequency maps
      const combinedMap = new Map<number, number>()

      for (const [frequencyMap, multiplicity] of values) {
        for (const [value, frequencyCount] of frequencyMap.entries()) {
          const currentCount = combinedMap.get(value) || 0
          combinedMap.set(value, currentCount + frequencyCount * multiplicity)
        }
      }

      return combinedMap
    },
    postMap: (result: Map<number, number>) => {
      if (result.size === 0) return 0

      let modeValue = 0
      let maxFrequency = 0

      for (const [value, frequency] of result.entries()) {
        if (frequency > maxFrequency) {
          maxFrequency = frequency
          modeValue = value
        }
      }

      return modeValue
    },
  }
}

export const groupByOperators = {
  sum,
  count,
  avg,
  min,
  max,
  median,
  mode,
}
