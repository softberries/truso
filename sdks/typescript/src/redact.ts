/**
 * What Node's `util.inspect` and `console.log` print of the objects of an answer: the harmless
 * fields, as the Python SDK's models do, and nothing of payloads, ids, cursors or reasons. The
 * objects themselves are unchanged.
 */

// The registry symbol Node looks for, so that nothing is imported from `node:`.
const HOOK = Symbol.for("nodejs.util.inspect.custom");

/** The only fields that are printed. */
const SHOWN = ["seq", "partition", "offset", "status", "kind", "more"];
// What such a field holds as text. Anything else is not printed.
const PRINTABLE = /^[A-Za-z_]{1,64}$/;

function summary(value: object, tag: string): string {
  const fields = SHOWN.flatMap((name) => {
    const field = (value as { [name: string]: unknown })[name];
    if (typeof field === "number" || typeof field === "boolean") return [`${name}: ${field}`];
    if (typeof field === "string" && PRINTABLE.test(field)) return [`${name}: '${field}'`];
    return [];
  });
  return fields.length === 0 ? `${tag} {}` : `${tag} { ${fields.join(", ")} }`;
}

/**
 * Gives `root` and every object in it, apart from payloads, a non-enumerable inspect method.
 * `root` is printed as `tag`, the objects directly below it as `childTag`.
 */
export function redact<T extends object>(root: T, tag: string, childTag = "Object"): T {
  // A list, not recursion: an answer may be nested deeper than the call stack.
  const pending: [unknown, string][] = [[root, tag]];
  for (let next = pending.pop(); next !== undefined; next = pending.pop()) {
    const [value, name] = next;
    if (typeof value !== "object" || value === null) continue;
    if (Array.isArray(value)) {
      for (const element of value) pending.push([element, name]);
      continue;
    }
    Object.defineProperty(value, HOOK, { value: () => summary(value, name), configurable: true });
    for (const [key, child] of Object.entries(value)) {
      // The payload is the caller's own data, printed if it is asked for by name.
      if (key !== "payload") pending.push([child, value === root ? childTag : "Object"]);
    }
  }
  return root;
}
