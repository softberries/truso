// The merchant portal of the demo: follows disputes and answers those that wait for the merchant.
//
//   TRUSO_TOKEN=... node portal.ts <gateway> --reply-to K [--decision fight|accept]
//                                  [--timeout-s N] <dispute>...
//
// It follows each dispute's outputs (a stream per agent, which resumes after a lost connection),
// replies to the first K waits it sees and prints one JSON line per reply. The token needs `read`
// and `reply` on `dispute`. Exit code 0 only if K replies were taken.

import { parseArgs } from "node:util";
import { Client, WaitNotOpen } from "truso";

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
const signal = AbortSignal.any([enough.signal, AbortSignal.timeout(timeoutS * 1000)]);
// Replies being made or taken, and those taken.
let claimed = 0;
let taken = 0;
if (replyTo === 0) enough.abort();

/** Follows one dispute until it asks for the merchant, or can no longer do so. */
async function handle(dispute: string): Promise<void> {
  const agent = client.agent("dispute", dispute);
  for await (const output of agent.follow({ signal })) {
    // The runtime's own output of a wait has no `type`.
    const payload = output.payload as { type?: string; wait_id?: string };
    if (payload.type === "decided" || payload.type === "needs_human") return;
    if (payload.type !== "needs_merchant" || payload.wait_id === undefined) continue;
    if (claimed >= replyTo) return;
    claimed += 1;
    const waitId = payload.wait_id;
    try {
      const outcome = await agent.reply(
        waitId,
        { decision, note: "Reply from the merchant portal." },
        { wait: "processed", idempotencyKey: `portal-${waitId}`, signal },
      );
      console.log(
        JSON.stringify({ dispute_id: dispute, wait_id: waitId, decision, outcome: outcome.kind }),
      );
      taken += 1;
      if (taken === replyTo) enough.abort();
    } catch (error) {
      // Answered or expired before we got to it: the reply goes to another dispute.
      if (!(error instanceof WaitNotOpen)) throw error;
      claimed -= 1;
    }
    return;
  }
}

const queue = [...disputes];
async function worker(): Promise<void> {
  for (let next = queue.shift(); next !== undefined && !signal.aborted; next = queue.shift()) {
    try {
      await handle(next);
    } catch (error) {
      if (!signal.aborted) throw error;
    }
  }
}

await Promise.all(Array.from({ length: Math.min(AT_ONCE, queue.length) }, worker));
if (taken !== replyTo) {
  console.error(`portal: expected ${replyTo} replies, ${taken} were taken`);
  process.exit(1);
}
