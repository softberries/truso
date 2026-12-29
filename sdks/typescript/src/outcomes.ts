/**
 * What became of a command that the gateway stored.
 *
 * Every outcome says where the command is stored. The key and the agent's output are read by name
 * only: they are not enumerable, so printing or serialising an outcome shows neither.
 */
import type { Output } from "./models.js";

abstract class Outcome {
  /** Where the command is stored. */
  readonly partition: number;
  /** Where the command is stored. */
  readonly offset: number;
  #idempotencyKey: string | undefined;

  constructor(partition: number, offset: number, idempotencyKey: string | undefined) {
    this.partition = partition;
    this.offset = offset;
    this.#idempotencyKey = idempotencyKey;
  }

  /** The key the command was sent with; `undefined` for `erase` and `regenerate`. */
  get idempotencyKey(): string | undefined {
    return this.#idempotencyKey;
  }
}

/** The command is stored. Nothing was waited for. */
export class Stored extends Outcome {
  readonly kind = "stored";
}

/** The agent accepted the command. */
export class Accepted extends Outcome {
  readonly kind = "accepted";
  /** Of the command's first journal record. */
  readonly seq: number;
  #output: Output | undefined;

  constructor(
    partition: number,
    offset: number,
    idempotencyKey: string | undefined,
    seq: number,
    output: Output | undefined,
  ) {
    super(partition, offset, idempotencyKey);
    this.seq = seq;
    this.#output = output;
  }

  /**
   * With `wait: "output"`, what the agent put out after it, where there can be one. Printing it in
   * Node is cut; `JSON.stringify` and a browser console are not.
   */
  get output(): Output | undefined {
    return this.#output;
  }
}

/** The agent had already accepted a command with this key. */
export class Duplicate extends Outcome {
  readonly kind = "duplicate";
  /** Whether this answered a retry: an earlier attempt may then have been the one accepted. */
  readonly afterRetry: boolean;

  constructor(
    partition: number,
    offset: number,
    idempotencyKey: string | undefined,
    afterRetry: boolean,
  ) {
    super(partition, offset, idempotencyKey);
    this.afterRetry = afterRetry;
  }
}

/** The command is stored, and the wait ended without a result. */
export class Pending extends Outcome {
  readonly kind = "pending";
  /** Set if the command was accepted and only an output after it is missing. */
  readonly seq: number | undefined;

  constructor(
    partition: number,
    offset: number,
    idempotencyKey: string | undefined,
    seq: number | undefined,
  ) {
    super(partition, offset, idempotencyKey);
    this.seq = seq;
  }
}

/** What `send`, `reply`, `erase` and `regenerate` resolve to. */
export type SendOutcome = Stored | Accepted | Duplicate | Pending;

/** In a stream: outputs may have been left out here. */
export interface Gap {
  readonly kind: "gap";
}

/** The {@link Gap} that the streams yield. */
export const GAP: Gap = Object.freeze({ kind: "gap" });

/** Tells a {@link Gap} from an output, which has no `kind`. */
export function isGap(item: Output | Gap): item is Gap {
  return "kind" in item && item.kind === "gap";
}
