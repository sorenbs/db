import { UnaryOperator } from '../graph.js'
import { MultiSet } from '../multiset.js'
import { GroupKeyCache } from '../utils.js'
import type {
  DifferenceStreamReader,
  DifferenceStreamWriter,
} from '../graph.js'
import type { KeyValue } from '../types.js'
import type { GroupKey, IncrementalAggregateStep } from './groupBy.js'

type NumericArrayGroupState<K, R> = {
  keyString: string
  key: K
  totalMultiplicity: number
  values: Array<number>
  output: R | undefined
  touched: boolean
}

/**
 * Monomorphic state for three or more registered built-in numeric aggregates
 * (sum/count) with no post-map: numbers are stored in a packed array and each
 * signed delta is applied with an inline multiply-add, skipping the generic
 * per-aggregate `add` dispatch. Emission order, residual-state retention, and
 * zero-state removal are identical to NumericPairGroupByOperator.
 */
export class NumericArrayGroupByOperator<
  T,
  K extends GroupKey,
  R extends GroupKey,
> extends UnaryOperator<T, KeyValue<string, R>> {
  #keyExtractor: (data: T) => K
  readonly #keyCache = new GroupKeyCache()
  #names: Array<string>
  #preMaps: Array<(data: T) => unknown>

  #states = new Map<string, NumericArrayGroupState<K, R>>()
  readonly #touchedScratch: Array<NumericArrayGroupState<K, R>> = []

  constructor(
    id: number,
    input: DifferenceStreamReader<T>,
    output: DifferenceStreamWriter<KeyValue<string, R>>,
    keyExtractor: (data: T) => K,
    aggregates: Array<IncrementalAggregateStep<T>>,
  ) {
    super(id, input, output)
    this.#keyExtractor = keyExtractor
    this.#names = aggregates.map((aggregate) => aggregate.name)
    this.#preMaps = aggregates.map((aggregate) => aggregate.preMap)
  }

  run(): void {
    const preMaps = this.#preMaps
    const width = preMaps.length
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
          const values = new Array<number>(width)
          for (let index = 0; index < width; index++) values[index] = 0
          state = {
            keyString,
            key,
            totalMultiplicity: 0,
            values,
            output: undefined,
            touched: false,
          }
          this.#states.set(keyString, state)
        }

        state.totalMultiplicity += multiplicity
        const values = state.values
        for (let index = 0; index < width; index++) {
          values[index] =
            values[index]! + (preMaps[index]!(data) as number) * multiplicity
        }
        if (!state.touched) {
          state.touched = true
          touchedStates.push(state)
        }
      }
    }

    const result: Array<[[string, R], number]> = []
    const names = this.#names
    for (const state of touchedStates) {
      state.touched = false

      if (state.output) {
        result.push([[state.keyString, state.output], -1])
      }

      if (state.totalMultiplicity > 0) {
        const nextOutput: Record<string, unknown> = {}
        Object.assign(nextOutput, state.key)
        for (let index = 0; index < width; index++) {
          nextOutput[names[index]!] = state.values[index]
        }
        state.output = nextOutput as R
        result.push([[state.keyString, state.output], 1])
      } else {
        state.output = undefined
      }

      if (state.totalMultiplicity === 0) {
        let allZero = true
        for (let index = 0; index < width; index++) {
          if (state.values[index] !== 0) {
            allZero = false
            break
          }
        }
        if (allZero) {
          this.#states.delete(state.keyString)
        }
      }
    }

    touchedStates.length = 0

    if (result.length > 0) {
      this.output.sendData(new MultiSet(result))
    }
  }
}

