export { exact, postgres, postgres as default } from "./compat.ts";
export type { Options, PendingQuery, ReservedSql, Sql, TransactionSql, WatchTypes } from "./compat.ts";
// postgres.js's other types, under its names, so that its codebases' type imports change their specifier alone.
export type { ConnectTrace, Error, Fragment, Helper, ISql, Notice, NoticeEvent, Parameter, ParsedOptions, PoolEvent, PostgresType, QueryTrace, ReplicationEvent, Row, RowList, TransactionTrace } from "postgres";
export { liveChannel } from "./live.ts";
export type { LiveTrace } from "./live.ts";
export { ConnectionError, PostgresError } from "./errors.ts";
export type { LiveBatch, LiveEvent, LiveQuery, LiveQueryOptions, LiveStatus, LiveWait, RowAdded, RowChanged, RowEvent, RowRemoved, SyncOptions, ValueEvent, WatchHandlers, WatchOptions } from "./live.ts";
export { LiveError } from "./live.ts";
export type { Identity } from "./identity.ts";
export type { Connection } from "./connections.ts";
export type { PostgresQuery, StandardQueryV1, StandardTypedV1, StandardWatchV1 } from "./standard.ts";
export type { ListResult, Watchable, WatchNeedsATotalOrder } from "./statement.ts";
