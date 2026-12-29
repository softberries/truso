// The SDK against the gateway's OpenAPI document, `sdks/openapi.json`.
import { execFile } from "node:child_process";
import { mkdtemp, readFile, rmdir, unlink } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { expect, test } from "vitest";

interface MediaType {
  examples?: { [name: string]: { value: unknown } };
}

interface Operation {
  operationId: string;
  responses: { [status: string]: { content?: { [type: string]: MediaType } } };
}

interface Document {
  paths: { [path: string]: { [method: string]: Operation } };
  components: { schemas: { [name: string]: { enum?: string[] } } };
}

const PACKAGE = fileURLToPath(new URL("..", import.meta.url));
const DOCUMENT = JSON.parse(
  await readFile(join(PACKAGE, "..", "openapi.json"), "utf-8"),
) as Document;
const GENERATOR_TIMEOUT_MS = 60_000;

/** Every operation of the document. */
const OPERATIONS = Object.values(DOCUMENT.paths)
  .flatMap((path) => Object.values(path))
  .filter((operation) => typeof operation === "object" && "operationId" in operation);

test(
  "generated types are current",
  async () => {
    const work = await mkdtemp(join(tmpdir(), "truso-openapi-"));
    const fresh = join(work, "openapi.d.ts");
    try {
      await promisify(execFile)(join(PACKAGE, "scripts", "generate.sh"), [fresh], {
        timeout: GENERATOR_TIMEOUT_MS,
      });
      const committed = join(PACKAGE, "src", "generated", "openapi.d.ts");
      const current = (await readFile(fresh, "utf-8")) === (await readFile(committed, "utf-8"));

      expect(current, "src/generated/openapi.d.ts is out of date: run pnpm generate").toBe(true);
    } finally {
      await unlink(fresh).catch(() => {});
      await rmdir(work);
    }
  },
  GENERATOR_TIMEOUT_MS,
);

test("every component schema has an alias", async () => {
  const source = await readFile(join(PACKAGE, "src", "models.ts"), "utf-8");
  const exported = new Set(
    Array.from(source.matchAll(/^export type (\w+) =/gm), (match) => match[1]),
  );
  const expected = Object.keys(DOCUMENT.components.schemas).map((name) =>
    name === "Error" ? "ErrorResponse" : name,
  );

  expect([...expected, "JournalRecord"].filter((name) => !exported.has(name))).toEqual([]);
  expect(exported).not.toContain("Error");
});

test("error examples have the documented shape", () => {
  const codes = DOCUMENT.components.schemas["ErrorCode"]?.enum;
  const examples = OPERATIONS.flatMap((operation) => Object.entries(operation.responses))
    .filter(([status]) => Number(status) >= 400)
    .flatMap(([, response]) => Object.values(response.content ?? {}))
    .flatMap((media) => Object.values(media.examples ?? {}))
    .map((example) => example.value as { error: { code: unknown; message: unknown } });

  expect(examples).not.toHaveLength(0);
  for (const { error } of examples) {
    expect(codes).toContain(error.code);
    expect(error.message).toBeTypeOf("string");
  }
});

// Fails until the client exists: the task that completes `COVERED` removes the mark.
test.fails("every operation is covered", async () => {
  // Not literals, so that a module that does not exist yet fails this test and nothing else.
  const operationsModule = "../src/operations.ts";
  const indexModule = "../src/index.ts";
  const { COVERED } = (await import(/* @vite-ignore */ operationsModule)) as {
    COVERED: Record<string, string>;
  };
  const exported = (await import(/* @vite-ignore */ indexModule)) as Record<
    string,
    { prototype?: Record<string, unknown> } | undefined
  >;

  expect(Object.keys(COVERED).sort()).toEqual(
    OPERATIONS.map((operation) => operation.operationId).sort(),
  );
  for (const [operationId, dotted] of Object.entries(COVERED)) {
    const [className = "", method = ""] = dotted.split(".");
    expect(exported[className]?.prototype?.[method], `${operationId}: ${dotted}`).toBeTypeOf(
      "function",
    );
  }
});
