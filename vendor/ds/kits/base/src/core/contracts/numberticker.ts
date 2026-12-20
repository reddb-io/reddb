/** How a NumberTicker writes its number. */
export type NumberTickerFormat = "count" | "duration" | "bytes";

/** Which family a NumberTicker sets its figures in. */
export type NumberTickerFamily = "code" | "inherit";

/** Portable NumberTicker properties shared by native adapters. */
export interface NumberTickerContract {
  /**
   * The number to show: a row count, a response time in milliseconds, a size
   * in bytes. Each new value is counted toward from the one on screen, keeping
   * its speed when the value moves mid-count; calm or reduced motion shows it
   * at once. Paint only: assistive technology reads the final value.
   */
  value: number;
  /**
   * How the number is written: `count` rounds and groups digits ("1,204");
   * `duration` reads milliseconds ("38 ms", "<1 ms", "1.24 s"); `bytes` reads
   * a size in 1024 steps ("813 B", "1.5 KB", "12 MB"). Defaults to `count`.
   */
  format?: NumberTickerFormat;
  /**
   * The figures' family: `code` sets the code family; `inherit` keeps the
   * surrounding text's, as in a sans response line ("3 ms · 813 B"). Both keep
   * tabular figures (the font's `tnum`), so the width never jitters while it
   * counts. Defaults to `code`.
   */
  family?: NumberTickerFamily;
}
