// Which expandable panels unfold as they open: framework-neutral, so Svelte,
// React and GPUI (`native/gpui/src/base/motion.rs`, `Unfolds`) agree.

/**
 * Remembers which panels have been seen closed. A panel unfolds (carries
 * `data-unfold`, which the Tokens Layer wipes open on the gentle spring) only
 * when it opens after that: one already open on first render, on hydration or
 * when a view is restored appears in its final state.
 */
export class UnfoldTracker {
  readonly #closed = new Set<string>();

  /**
   * Reads every panel's key and the open ones; returns the open keys that
   * unfold. Reading the same state twice gives the same answer, so a render
   * that runs twice is safe.
   */
  update(all: readonly string[], open: readonly string[]): ReadonlySet<string> {
    const opened = new Set(open);
    for (const key of all) if (!opened.has(key)) this.#closed.add(key);
    return new Set(open.filter((key) => this.#closed.has(key)));
  }
}
