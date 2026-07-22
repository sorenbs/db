import { MultiSet } from './multiset.js'
import type { MultiSetArray } from './multiset.js'
import type {
  IDifferenceStreamReader,
  IDifferenceStreamWriter,
  IOperator,
} from './types.js'

/**
 * A read handle to a dataflow edge that receives data from a writer.
 */
const EMPTY_QUEUE: Array<never> = []

/**
 * Mutable box shared between a writer and one reader so the reader can hand
 * the filled message array back to the caller and install a fresh one,
 * avoiding any per-drain copying or splicing.
 */
type QueueBox<T> = { items: Array<MultiSet<T>> }

export class DifferenceStreamReader<T> implements IDifferenceStreamReader<T> {
  #box: QueueBox<T>

  constructor(box: QueueBox<T>) {
    this.#box = box
  }

  drain(): Array<MultiSet<T>> {
    const items = this.#box.items
    if (items.length === 0) return EMPTY_QUEUE
    this.#box.items = []
    return items
  }

  isEmpty(): boolean {
    return this.#box.items.length === 0
  }
}

/**
 * A write handle to a dataflow edge that is allowed to publish data.
 */
export class DifferenceStreamWriter<T> implements IDifferenceStreamWriter<T> {
  #boxes: Array<QueueBox<T>> = []

  sendData(collection: MultiSet<T> | MultiSetArray<T>): void {
    if (!(collection instanceof MultiSet)) {
      collection = new MultiSet(collection)
    }

    for (const box of this.#boxes) {
      box.items.push(collection)
    }
  }

  newReader(): DifferenceStreamReader<T> {
    const box: QueueBox<T> = { items: [] }
    this.#boxes.push(box)
    return new DifferenceStreamReader(box)
  }
}

/**
 * A generic implementation of a dataflow operator (node) that has multiple incoming edges (read handles) and
 * one outgoing edge (write handle).
 */
export abstract class Operator<T> implements IOperator<T> {
  protected inputs: Array<DifferenceStreamReader<T>>
  protected output: DifferenceStreamWriter<T>

  constructor(
    public id: number,
    inputs: Array<DifferenceStreamReader<T>>,
    output: DifferenceStreamWriter<T>,
  ) {
    this.inputs = inputs
    this.output = output
  }

  abstract run(): void

  hasPendingWork(): boolean {
    const inputs = this.inputs
    for (let index = 0; index < inputs.length; index++) {
      if (!inputs[index]!.isEmpty()) return true
    }
    return false
  }
}

/**
 * A convenience implementation of a dataflow operator that has a handle to one
 * incoming stream of data, and one handle to an outgoing stream of data.
 */
export abstract class UnaryOperator<Tin, Tout = Tin> extends Operator<
  Tin | Tout
> {
  constructor(
    public id: number,
    inputA: DifferenceStreamReader<Tin>,
    output: DifferenceStreamWriter<Tout>,
  ) {
    super(id, [inputA], output)
  }

  inputMessages(): Array<MultiSet<Tin>> {
    return this.inputs[0]!.drain() as Array<MultiSet<Tin>>
  }
}

/**
 * A convenience implementation of a dataflow operator that has a handle to two
 * incoming streams of data, and one handle to an outgoing stream of data.
 */
export abstract class BinaryOperator<T> extends Operator<T> {
  constructor(
    public id: number,
    inputA: DifferenceStreamReader<T>,
    inputB: DifferenceStreamReader<T>,
    output: DifferenceStreamWriter<T>,
  ) {
    super(id, [inputA, inputB], output)
  }

  inputAMessages(): Array<MultiSet<T>> {
    return this.inputs[0]!.drain()
  }

  inputBMessages(): Array<MultiSet<T>> {
    return this.inputs[1]!.drain()
  }
}

/**
 * Base class for operators that process a single input stream
 */
export abstract class LinearUnaryOperator<T, U> extends UnaryOperator<T | U> {
  abstract inner(collection: MultiSet<T | U>): MultiSet<U>

  run(): void {
    for (const message of this.inputMessages()) {
      this.output.sendData(this.inner(message))
    }
  }
}
