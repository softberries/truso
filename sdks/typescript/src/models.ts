/**
 * The component schemas of the gateway's OpenAPI document, under the document's names.
 *
 * Names are the wire's, with two exceptions: the `Error` schema is `ErrorResponse`, so that the
 * global `Error` is never shadowed, and `Record` is also `JournalRecord`, because importing
 * `Record` hides the built-in type of that name.
 */
import type { components } from "./generated/openapi.js";

type Schemas = components["schemas"];

/** The agent accepted the command. */
export type Accepted = Schemas["Accepted"];
/** A payload held in the blob store. */
export type Blob = Schemas["Blob"];
/** Where the command that caused a record is stored. */
export type Cause = Schemas["Cause"];
/** The answer to a command once the agent has decided on it. */
export type CommandDecided = Schemas["CommandDecided"];
/**
 * The 202 answer: {@link Stored}, or {@link Pending} if the wait ended without the output the
 * caller asked for.
 */
export type CommandStored = Schemas["CommandStored"];
/** A command that was set aside as unprocessable. */
export type DeadLetter = Schemas["DeadLetter"];
/** A page of dead letters. */
export type DeadLetterPage = Schemas["DeadLetterPage"];
/** The agent had already accepted a command with this `Idempotency-Key`. */
export type Duplicate = Schemas["Duplicate"];
/** The body of an error answer; the document's `Error` schema. */
export type ErrorResponse = Schemas["Error"];
/** The code and message of an error. */
export type ErrorBody = Schemas["ErrorBody"];
/** The code of a gateway error. */
export type ErrorCode = Schemas["ErrorCode"];
/** The data of a stream's `gap` event. */
export type Gap = Schemas["Gap"];
/** One output of an agent. */
export type Output = Schemas["Output"];
/** A page of outputs. */
export type OutputPage = Schemas["OutputPage"];
/** The node that owns a partition. */
export type Owner = Schemas["Owner"];
/** The owners of an agent type's partitions. */
export type Owners = Schemas["Owners"];
/** The other agent of a record. */
export type Peer = Schemas["Peer"];
/**
 * The command is stored, and the wait ended without the output the caller asked for: at its
 * timeout, or because the gateway stopped or could not follow the agent. With `seq` the command
 * was accepted and only the output is missing.
 */
export type Pending = Schemas["Pending"];
/** One record of an agent's journal. */
export type Record = Schemas["Record"];
/** {@link Record}, under a name that hides no built-in type. */
export type JournalRecord = Record;
/** A page of journal records. */
export type RecordPage = Schemas["RecordPage"];
/** The command was rejected. */
export type Rejected = Schemas["Rejected"];
/** The code and message of a rejection. */
export type RejectionBody = Schemas["RejectionBody"];
/** The code of a rejection. */
export type RejectionCode = Schemas["RejectionCode"];
/** The command is stored. */
export type Stored = Schemas["Stored"];
/** When the gateway answers a command. */
export type Wait = Schemas["Wait"];
