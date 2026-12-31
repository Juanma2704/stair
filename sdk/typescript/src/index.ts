// SPDX-License-Identifier: Apache-2.0
// stairlabs: the TypeScript client for the stair Table API (P19.1).

export {
  anyApi,
  type ApiFromModule,
  type FunctionArgs,
  type FunctionReference,
  type FunctionReturnType,
  type OptionalRestArgs,
} from "./api.ts";
export {
  Client,
  Fn,
  type AnySchema,
  type ArgsOf,
  type ConnectOptions,
  type FunctionName,
  type InsertOf,
  type Param,
  type ParamValue,
  type ResultOf,
  type RowOf,
  type Schema,
  type TableName,
} from "./client.ts";
export {
  ConflictError,
  InvalidRequestError,
  NotFoundError,
  PartialWriteError,
  PermissionDeniedError,
  StairError,
  RetryableError,
  TransportError,
  type RowRange,
} from "./errors.ts";
export { Files, type FileInfo, type FileList } from "./files.ts";
export { RequestHeaders, type Interceptor, type ReplyView, type RequestView } from "./interceptors.ts";
export type {
  Column,
  DescribedColumn,
  Limits,
  ReadResult,
  ServerInfo,
  Source,
  StatementResult,
  TableDescription,
  TableSummary,
  Whoami,
} from "./results.ts";
export {
  Sources,
  type Connector,
  type CreatedSource,
  type NewSource,
  type Preview,
  type PreviewRequest,
  type SourceChange,
  type SourceColumn,
  type SourceDetail,
  type SourceSchedule,
  type SourcesOptions,
  type SourceSummary,
  type SourceTable,
  type TableKind,
} from "./sources.ts";
export { FilteredWrite, Read, Table, Write, type ColumnOf, type FilterValue, type Scalar } from "./table.ts";
