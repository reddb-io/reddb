import type { NumberTickerFormat } from "@reddb-io/design-system/base";
import type { Tone } from "@reddb-io/design-system/base/recipes";
import type { StatusBarSize } from "../../composites/status-bar.variants";

/** One short reading in a StatusBar: a branch, a connection, a cursor position. */
export interface StatusBarItem {
  /** Stable identity, passed to `onselect` when the item is pressed. */
  id: string;
  /** The words the item shows, after `value` when one is set: `rows` in "1,204 rows". May be empty. */
  label: string;
  /**
   * A number the reading leads with, such as a query's row count or its time,
   * drawn by Base's NumberTicker: tabular figures that count toward each new
   * value on the settle spring; calm or reduced motion shows it at once.
   * Assistive technology reads the final value.
   */
  value?: number;
  /**
   * How `value` is written: `count` groups its digits ("1,204"); `duration`
   * reads milliseconds ("38 ms", "1.24 s"); `bytes` reads a size ("813 B",
   * "1.5 KB"). Defaults to `count`.
   */
  format?: NumberTickerFormat;
  /** Which end of the bar the item sits at. Defaults to `start`. */
  side?: "start" | "end";
  /** What the reading means. A feedback tone draws a status mark before the label; the label still carries the meaning. */
  tone?: Tone;
  /** A longer description, shown on hover and announced with the label. */
  description?: string;
  /** The item can be pressed: it renders as a button that calls `onselect`. */
  interactive?: boolean;
  /**
   * The reading is on: a pressed filter or an active mode. It wears the shared
   * selection language, and a pressable item announces it as pressed.
   */
  selected?: boolean;
}

/** Portable StatusBar properties shared by native adapters. */
export interface StatusBarContract {
  /** Names the bar for assistive technology. Defaults to `"Status"`. */
  label?: string;
  /** The readings, in order; each sits at its `side`. */
  items: StatusBarItem[];
  /** Height and type, relative to Density: `xs`, `sm` (the default), `md` or `lg`. */
  size?: StatusBarSize;
}
