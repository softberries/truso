// The merchant portal of the demo: follows disputes and answers those that wait for the merchant.
//
//   TRUSO_TOKEN=... node portal.ts <gateway> --reply-to K [--decision fight|accept]
//                                  [--timeout-s N] <dispute>...
//
// It reads each dispute's outputs, follows those that have not yet asked for the merchant (a stream
// per agent, which resumes after a lost connection) and replies to waits that are still open until K
// replies are new ones. A dispute whose listing already shows `merchant_replied`, `expired`,
// `decided` or `needs_human` is left alone. One JSON line per new reply, and nothing else, on
// standard output: {"dispute_id","wait_id","decision","outcome"}. The token needs `read` and `reply`
// on `dispute`.
//
// Exit code 0: K new replies. 3: every dispute was looked at and fewer than K replies could be made
// (standard error says how many). 1: an error, the deadline, or a reply whose fate is unknown.

import { parseArgs } from "node:util";
import { Client, StorageFailed, WaitNotOpen } from "truso";

/** Streams held open at once. */
const AT_ONCE = 32;

const { values, positionals } = parseArgs({
  allowPositionals: true,
  options: {
    "reply-to": { type: "string" },
    decision: { type: "string", default: "fight" },
    "timeout-s": { type: "string", default: "120" },
  },
});
const [gateway, ...disputes] = positionals;
const replyTo = Number(values["reply-to"]);
const timeoutS = Number(values["timeout-s"]);
const decision = values.decision;
if (
  gateway === undefined ||
  disputes.length === 0 ||
  !Number.isInteger(replyTo) ||
  replyTo < 0 ||
  !(timeoutS > 0) ||
  (decision !== "fight" && decision !== "accept")
) {
  console.error(
    "usage: node portal.ts <gateway> --reply-to K [--decision fight|accept] <dispute>...",
  );
  process.exit(2);
}

const client = new Client(gateway, process.env["TRUSO_TOKEN"]);
const enough = new AbortController();
const deadline = AbortSignal.timeout(timeoutS * 1000);
const signal = AbortSignal.any([enough.signal, deadline]);
/** Outputs after which a dispute has no wait left to answer. */
const CLOSED = new Set(["merchant_replied", "expired", "decided", "needs_human"]);

interface Wait {
  dispute: string;
  waitId: string;
}

// Open waits not yet replied to, replies being made, new replies, and replies of unknown fate.
const open: Wait[] = [];
let inFlight = 0;
let taken = 0;
let unknown = 0;
if (replyTo === 0) enough.abort();

/** The dispute's open wait; `undefined` if it has none and will get none. */
async function openWait(dispute: string): Promise<Wait | undefined> {
  const agent = client.agent("dispute", dispute);
  // The runtime's own output of a wait has no `type`.
  type Payload = { type?: string; wait_id?: string };
  let waitId: string | undefined;
  // The whole listing first: a wait in it may have been answered or have expired since.
  for await (const output of agent.outputs({ signal })) {
    const payload = output.payload as Payload;
    if (CLOSED.has(payload.type ?? "")) return undefined;
    if (payload.type === "needs_merchant") waitId = payload.wait_id;
  }
  if (waitId !== undefined) return { dispute, waitId };
  for await (const output of agent.follow({ signal })) {
    const payload = output.payload as Payload;
    if (CLOSED.has(payload.type ?? "")) return undefined;
    if (payload.type === "needs_merchant" && payload.wait_id !== undefined) {
      return { dispute, waitId: payload.wait_id };
    }
  }
  return undefined;
}

/** Replies to one wait. Counts it only if this reply is what the agent took. */
async function reply({ dispute, waitId }: Wait): Promise<void> {
  try {
    const outcome = await client
      .agent("dispute", dispute)
      .reply(
        waitId,
        { decision, note: "Reply from the merchant portal." },
        { wait: "processed", idempotencyKey: `portal-${waitId}`, signal },
      );
    // A duplicate that did not answer a retry of this call was sent by an earlier one.
    if (outcome.kind === "accepted" || (outcome.kind === "duplicate" && outcome.afterRetry)) {
      console.log(
        JSON.stringify({ dispute_id: dispute, wait_id: waitId, decision, outcome: outcome.kind }),
      );
      taken += 1;
      if (taken === replyTo) enough.abort();
    } else if (outcome.kind !== "duplicate") {
      // Stored, and it may still be applied: no other dispute takes its place.
      unknown += 1;
      console.error(`portal: the reply to ${dispute} was ${outcome.kind}: not counted`);
    }
  } catch (error) {
    // Answered or expired before we got to it.
    if (!(error instanceof WaitNotOpen)) throw error;
  }
}

/** Replies to open waits while replies are still wanted. A wait stays until one of them needs it. */
async function replyWhileWanted(): Promise<void> {
  while (taken + unknown + inFlight < replyTo) {
    const wait = open.shift();
    if (wait === undefined) return;
    inFlight += 1;
    try {
      await reply(wait);
    } finally {
      inFlight -= 1;
    }
  }
}

const queue = [...disputes];
async function worker(): Promise<void> {
  for (let next = queue.shift(); next !== undefined && !signal.aborted; next = queue.shift()) {
    try {
      let wait: Wait | undefined;
      try {
        wait = await openWait(next);
      } catch (error) {
        // On Kafka a listing can fail in passing: once more, at the back of the queue.
        if (!(error instanceof StorageFailed)) throw error;
        queue.push(next);
        continue;
      }
      if (wait !== undefined) open.push(wait);
      await replyWhileWanted();
    } catch (error) {
      if (!signal.aborted) throw error;
    }
  }
}

await Promise.all(Array.from({ length: Math.min(AT_ONCE, queue.length) }, worker));
if (taken !== replyTo) {
  const why = deadline.aborted ? "the deadline passed" : "no other wait was open";
  console.error(`portal: ${taken} new replies of ${replyTo} asked for; ${why}`);
  process.exit(deadline.aborted || unknown > 0 ? 1 : 3);
}
