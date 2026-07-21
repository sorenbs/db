import type { IStreamBuilder, PipedOperator } from './types.js'

type InnerJoinPipelineMetadata = {
  kind: `innerJoin`
  other: IStreamBuilder<any>
}

type MapPipelineMetadata = {
  kind: `map`
  project: (value: any) => any
}

type NumericPairGroupByPipelineMetadata = {
  kind: `numericPairGroupBy`
  fuseInnerJoinMap: (
    stream: IStreamBuilder<any>,
    other: IStreamBuilder<any>,
    project: (value: any) => any,
  ) => IStreamBuilder<any>
}

export type PipelineMetadata =
  | InnerJoinPipelineMetadata
  | MapPipelineMetadata
  | NumericPairGroupByPipelineMetadata

const pipelineMetadata = new WeakMap<
  PipedOperator<any, any>,
  PipelineMetadata
>()

export function annotatePipelineOperator<I, O>(
  operator: PipedOperator<I, O>,
  metadata?: PipelineMetadata,
): PipedOperator<I, O> {
  if (metadata) pipelineMetadata.set(operator, metadata)
  return operator
}

export function getPipelineMetadata(
  operator: PipedOperator<any, any>,
): PipelineMetadata | undefined {
  return pipelineMetadata.get(operator)
}
