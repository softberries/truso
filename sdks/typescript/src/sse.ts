/**
 * Server-sent events read from bytes, as they arrive. No I/O.
 *
 * Lines end with `\n`, `\r` or `\r\n`. One streaming decoder reads the whole response, so a chunk
 * may end anywhere: inside a character, or between `\r` and `\n`.
 */

/** One event. It holds payloads and ids: it is not handed to the caller. */
export interface SseEvent {
  /** `message` if the event did not name itself. */
  event: string;
  data: string;
  /** Of this event only; `undefined` if it had none. */
  id: string | undefined;
}

/** The events of one response. Comments are dropped. */
export class SseParser {
  // Skips a byte order mark at the start.
  #decoder = new TextDecoder();
  // The pieces of the line that has not ended.
  #line: string[] = [];
  #afterCr = false;
  #event = "";
  #data: string[] = [];
  #id: string | undefined;

  /** The events that `chunk` completes. */
  feed(chunk: Uint8Array): SseEvent[] {
    let text = this.#decoder.decode(chunk, { stream: true });
    // Nothing whole yet: what a `\r` before it was followed by is still not known.
    if (text === "") return [];
    if (this.#afterCr && text.startsWith("\n")) text = text.slice(1);
    this.#afterCr = text.endsWith("\r");
    const ended = text.split(/\r\n|\r|\n/);
    const rest = ended.pop()!;
    const events: SseEvent[] = [];
    for (const piece of ended) {
      this.#line.push(piece);
      const event = this.#read(this.#line.join(""));
      this.#line = [];
      if (event !== undefined) events.push(event);
    }
    if (rest !== "") this.#line.push(rest);
    return events;
  }

  #read(line: string): SseEvent | undefined {
    if (line === "") return this.#dispatch();
    if (line.startsWith(":")) return undefined;
    const colon = line.indexOf(":");
    const name = colon === -1 ? line : line.slice(0, colon);
    let value = colon === -1 ? "" : line.slice(colon + 1);
    if (value.startsWith(" ")) value = value.slice(1);
    if (name === "event") this.#event = value;
    else if (name === "data") this.#data.push(value);
    else if (name === "id" && !value.includes("\0")) this.#id = value;
    return undefined;
  }

  #dispatch(): SseEvent | undefined {
    const event =
      this.#data.length === 0
        ? undefined
        : { event: this.#event || "message", data: this.#data.join("\n"), id: this.#id };
    this.#event = "";
    this.#data = [];
    this.#id = undefined;
    return event;
  }
}
