// What the answers handed to the caller print in Node: safe fields only, with the data intact.
import { inspect } from "node:util";
import { describe, expect, test } from "vitest";
import { parseOwners, parsePage, parseSend } from "../../src/core.js";

const SECRETS = [
  "SENTINEL-AGENT",
  "SENTINEL-TEXT",
  "SENTINEL-OBJECT",
  "SENTINEL-CURSOR",
  "SENTINEL-WAIT",
  "SENTINEL-REASON",
  "SENTINEL-BASE64",
  "SENTINEL-UNKNOWN",
];

const encode = (value: unknown): Uint8Array => new TextEncoder().encode(JSON.stringify(value));

const PLACE = { partition: 3, offset: 41 };
const OUTPUT = {
  agent_id: "SENTINEL-AGENT",
  codec: "json",
  seq: 9,
  payload: { deep: { er: ["SENTINEL-OBJECT"] } },
  ...PLACE,
};
const TEXT_OUTPUT = { ...OUTPUT, payload: "SENTINEL-TEXT", payload_base64: "SENTINEL-BASE64" };
const RECORD = {
  seq: 9,
  kind: "message_sent",
  codec: "json",
  encrypted: false,
  time: "2026-01-01T00:00:00Z",
  call: "SENTINEL-WAIT",
  reason: "SENTINEL-REASON",
  payload: "SENTINEL-TEXT",
  blob: { hash: "SENTINEL-TEXT", media_type: "SENTINEL-TEXT", size: 1 },
  cause: PLACE,
  peer: { id: "SENTINEL-AGENT", type: "t", ask: "SENTINEL-WAIT" },
  // A field of a newer gateway.
  extra: [{ nested: { id: "SENTINEL-UNKNOWN" } }],
};
const DEAD = {
  ...PLACE,
  reason: "SENTINEL-REASON",
  key_present: true,
  payload_bytes: 4,
  payload: { agent: "SENTINEL-AGENT" },
};
const OWNERS = {
  partitions: 4,
  owners: [{ partition: 0, node_id: "SENTINEL-AGENT", address: "SENTINEL-TEXT", since: null }],
};

const pageOf = (...items: object[]) => ({ items, next: "SENTINEL-CURSOR", more: false });

const page = (value: unknown) => parsePage<object>(200, new Headers(), encode(value));

function accepted(output: object) {
  const body = encode({ status: "accepted", seq: 9, output, ...PLACE });
  const outcome = parseSend(200, new Headers(), body, { key: "k", attempt: 0 });
  if (outcome.kind !== "accepted") throw new Error(outcome.kind);
  return outcome.output;
}

function printed(value: unknown): string {
  return [
    inspect(value),
    inspect(value, { depth: 10, showHidden: true }),
    inspect({ wrapped: [value] }, { depth: 10, showHidden: true }),
    `${value}`,
    String(value),
  ].join("\n");
}

function expectNoSecret(value: unknown): void {
  const text = printed(value);
  for (const secret of SECRETS) expect(text).not.toContain(secret);
}

/** Every object of a value that the gateway's answer made, apart from payloads. */
function objectsOf(value: unknown): object[] {
  if (typeof value !== "object" || value === null) return [];
  const inner = Object.entries(value)
    .filter(([name]) => name !== "payload")
    .flatMap(([, child]) => objectsOf(child));
  return Array.isArray(value) ? inner : [value, ...inner];
}

const CASES: [string, object, () => unknown][] = [
  ["a page of outputs", pageOf(OUTPUT, TEXT_OUTPUT), () => page(pageOf(OUTPUT, TEXT_OUTPUT))],
  ["a page of journal records", pageOf(RECORD), () => page(pageOf(RECORD))],
  ["a page of dead letters", pageOf(DEAD), () => page(pageOf(DEAD))],
  ["the owners", OWNERS, () => parseOwners(200, new Headers(), encode(OWNERS))],
  ["accepted.output with an object", OUTPUT, () => accepted(OUTPUT)],
  ["accepted.output with a string", TEXT_OUTPUT, () => accepted(TEXT_OUTPUT)],
];

describe("printing what the gateway answered", () => {
  test.each(CASES)("%s prints no secret, nor does any object in it", (_name, _sent, read) => {
    const value = read();

    for (const object of objectsOf(value)) expectNoSecret(object);
    expectNoSecret(Object.values(value as object).filter(Array.isArray));
  });

  test.each(CASES)("%s still holds all of its data", (_name, sent, read) => {
    const value = read();

    expect(value).toStrictEqual(sent);
    expect(JSON.parse(JSON.stringify(value))).toStrictEqual(sent);
  });

  test("the safe fields are printed, under a tag", () => {
    expect(inspect(page(pageOf(RECORD)))).toBe("Page { more: false }");
    expect(inspect(page(pageOf(RECORD)).items[0])).toBe("Item { seq: 9, kind: 'message_sent' }");
    expect(inspect(accepted(OUTPUT))).toBe("Output { seq: 9, partition: 3, offset: 41 }");
    expect(inspect(parseOwners(200, new Headers(), encode(OWNERS)))).toBe("Owners {}");
  });

  test("a safe field that holds something else is not printed", () => {
    const item = { seq: "SENTINEL-TEXT", kind: "SENTINEL-TEXT", status: { a: "SENTINEL-TEXT" } };

    expectNoSecret(page(pageOf(item)).items[0]);
  });

  test("a deeply nested answer is read", () => {
    const deep = `${'{"a":'.repeat(100_000)}1${"}".repeat(100_000)}`;
    const body = `{"items":[{"extra":${deep}}],"next":"n","more":false}`;

    expect(parsePage(200, new Headers(), new TextEncoder().encode(body)).items).toHaveLength(1);
  });

  test("the hook is not enumerable, so a spread copy does not carry it", () => {
    const item = accepted(OUTPUT) as object;
    const hook = Symbol.for("nodejs.util.inspect.custom");

    expect(Object.getOwnPropertyDescriptor(item, hook)?.enumerable).toBe(false);
    expect(Object.keys(item)).toEqual(Object.keys(OUTPUT));
    const names: string[] = [];
    for (const name in item) names.push(name);
    expect(names).toEqual(Object.keys(OUTPUT));
    expect(Object.getOwnPropertySymbols({ ...item })).toEqual([]);
    // The copy is the caller's own object: it prints in full.
    expect(inspect({ ...item })).toContain("SENTINEL-AGENT");
    expect(inspect(structuredClone(item))).toContain("SENTINEL-AGENT");
  });
});
