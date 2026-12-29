/** TypeScript SDK for the Truso HTTP gateway. */
export {
  Agent,
  AgentType,
  type CallOptions,
  Client,
  type ClientOptions,
  type EraseOptions,
  type FollowOptions,
  type Page,
  type PageOptions,
  Pager,
  type RegenerateOptions,
  type SendOptions,
  type StreamOptions,
} from "./client.js";
export {
  ApiError,
  BadRequest,
  Forbidden,
  NotFound,
  NotReady,
  Overloaded,
  PayloadTooLarge,
  Rejected,
  StorageFailed,
  StorageUnavailable,
  TransportError,
  TrusoError,
  Unauthorized,
  UnexpectedResponse,
  WaitNotOpen,
} from "./errors.js";
// The outcomes and the error `Rejected` take the names that the schemas of the same name have.
export {
  Accepted,
  Duplicate,
  GAP,
  type Gap,
  isGap,
  Pending,
  type SendOutcome,
  Stored,
} from "./outcomes.js";
export type * from "./models.js";
export type { ItemStream } from "./streams.js";
