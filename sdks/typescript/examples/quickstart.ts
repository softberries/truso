// Sends commands to a counter agent and follows what it puts out.
//
// TRUSO_TOKEN holds a token with the `send` and `read` roles. TRUSO_URL (default
// http://127.0.0.1:18080) is the gateway, and TRUSO_TYPE (default `counter`) the name of its
// counter agent type.
import { Client } from "truso";

const token = process.env["TRUSO_TOKEN"];
if (token === undefined) throw new Error("set TRUSO_TOKEN");
const url = process.env["TRUSO_URL"] ?? "http://127.0.0.1:18080";
const client = new Client(url, token);
const agent = client.agent(process.env["TRUSO_TYPE"] ?? "counter", crypto.randomUUID());
const add = { Add: { amount: 1 } };
// A follow waits for new outputs, and reconnects, for as long as it is let.
const signal = AbortSignal.timeout(60_000);

const outcome = await agent.send(add, { wait: "output", signal });
console.log(outcome);
if (outcome.kind !== "accepted" || outcome.output === undefined) {
  throw new Error("no output within the wait: is a node running the type?");
}
console.log(outcome.output.payload);

for (let i = 0; i < 2; i += 1) console.log(await agent.send(add, { signal }));

// What is stored already, then what is new. Leaving the loop closes the stream.
let seen = 0;
for await (const output of agent.follow({ signal })) {
  console.log(output.seq, output.payload);
  seen += 1;
  if (seen === 3) break;
}
