import type { TerminalDemoLine, TerminalDemoAnswer } from "../models/terminaldemo";
/** Portable TerminalDemo properties shared by native adapters. */
export interface TerminalDemoContract {
    /** Short status text in the window's title bar. Defaults to `live`. */
    label?: string;
    /**
         * The script, typed line by line: each has a `kind` (`muted`, `prompt`, `ask` or `plain`), its
         * `text` and an optional `pauseAfter` in milliseconds. The full text is always in the served
         * HTML and exposed to assistive technology; typing only changes what is painted.
         */
    lines: readonly TerminalDemoLine[];
    /**
         * Optional result card, with a `title` and a `body`, that fades in after the last line has
         * typed. Like the lines, its text is in the served HTML before it is painted.
         */
    answer?: TerminalDemoAnswer;
    /** Milliseconds between typed characters. Defaults to `18`. */
    typeSpeed?: number;
    /** Milliseconds to wait before the first line starts typing. Defaults to `250`. */
    initialDelay?: number;
}
