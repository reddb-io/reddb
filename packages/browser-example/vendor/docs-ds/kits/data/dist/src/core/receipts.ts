// Which cells of a live table just took a new value, so each can show a write
// receipt: the success wash, held, then faded on the gentle spring (calm and
// reduced motion clear it at once). Framework-independent: the Svelte and React
// DataTable share it, and the GPUI Kit mirrors it in `base::motion::Receipts`.

/**
 * How long a receipt is remembered, in ms: the receipt runs 1.6 × the gentle
 * spring's 570ms at the slowest tempo, rounded up. A cell drawn later than
 * this (a virtualized row scrolled into view) shows no receipt.
 */
export const RECEIPT_MEMORY_MS = 1000;

/** One receipt's mark: `a` or `b`, alternating so a second change restarts it. */
export type ReceiptMark = "a" | "b";

/** A cell's identity: its row key and column key. */
export function receiptKey(row: string | number, column: string): string {
  return `${typeof row}:${row}\u0000${column}`;
}

function same(a: unknown, b: unknown): boolean {
  if (Object.is(a, b)) return true;
  return a instanceof Date && b instanceof Date && a.getTime() === b.getTime();
}

/**
 * Remembers each shown cell's value and which cells took a new one. A cell
 * gets a receipt only when its row and column were already shown: a first
 * load, a new row or a new column is not a write.
 */
export class ReceiptTracker {
  #values: Map<string, unknown> | undefined;
  #marked = new Map<string, { mark: ReceiptMark; at: number }>();

  /** Reads the shown cells (`[receiptKey, value]`) at `now`; returns the cells to mark. */
  update(cells: Iterable<readonly [string, unknown]>, now: number): Map<string, ReceiptMark> {
    const values = new Map<string, unknown>();
    for (const [key, value] of cells) {
      values.set(key, value);
      const before = this.#values;
      if (!before?.has(key) || same(before.get(key), value)) continue;
      const previous = this.#marked.get(key);
      const live = previous && now - previous.at < RECEIPT_MEMORY_MS;
      this.#marked.set(key, { mark: live && previous.mark === "a" ? "b" : "a", at: now });
    }
    this.#values = values;
    return this.current(now);
  }

  /** The cells whose receipt still shows at `now`. */
  current(now: number): Map<string, ReceiptMark> {
    const marked = new Map<string, ReceiptMark>();
    for (const [key, { mark, at }] of this.#marked) {
      if (now - at >= RECEIPT_MEMORY_MS || !this.#values?.has(key)) this.#marked.delete(key);
      else marked.set(key, mark);
    }
    return marked;
  }
}
