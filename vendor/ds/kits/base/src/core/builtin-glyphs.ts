/*! @license Built-in icon geometry: Copyright (c) 2026 Lucide Icons and Contributors.
 * Permission to use, copy, modify, and/or distribute this software for any
 * purpose with or without fee is hereby granted, provided that the above
 * copyright notice and this permission notice appear in all copies.
 * THE SOFTWARE IS PROVIDED "AS IS" AND THE AUTHOR DISCLAIMS ALL WARRANTIES
 * WITH REGARD TO THIS SOFTWARE INCLUDING ALL IMPLIED WARRANTIES OF
 * MERCHANTABILITY AND FITNESS. IN NO EVENT SHALL THE AUTHOR BE LIABLE FOR
 * ANY SPECIAL, DIRECT, INDIRECT, OR CONSEQUENTIAL DAMAGES OR ANY DAMAGES
 * WHATSOEVER RESULTING FROM LOSS OF USE, DATA OR PROFITS, WHETHER IN AN
 * ACTION OF CONTRACT, NEGLIGENCE OR OTHER TORTIOUS ACTION, ARISING OUT OF
 * OR IN CONNECTION WITH THE USE OR PERFORMANCE OF THIS SOFTWARE.
 */
import type { BuiltinIconName } from "./icon";

export type GlyphNode =
  | { d: string; fill?: "currentColor" }
  | { cx: string; cy: string; r: string }
  | { x: string; y: string; width: string; height: string; rx: string; ry?: string };

/** Renderer-independent Lucide geometry on the 24-unit viewBox. */
export const BUILTIN_GLYPHS: Readonly<Record<BuiltinIconName, readonly GlyphNode[]>> = {
  // Window buttons: a line, a square and two stacked squares, drawn thin and plain like a title bar's.
  "window-minimize": [
    { d: "M5 12h14" },
  ],
  "window-maximize": [
    { x: "5", y: "5", width: "14", height: "14", rx: "1" },
  ],
  "window-restore": [
    { x: "4", y: "8", width: "12", height: "12", rx: "1" },
    { d: "M8 8V5a1 1 0 0 1 1-1h10a1 1 0 0 1 1 1v10a1 1 0 0 1-1 1h-3" },
  ],
  search: [
    { d: "m21 21-4.34-4.34" },
    { cx: "11", cy: "11", r: "8" },
  ],
  funnel: [
    { d: "M10 20a1 1 0 0 0 .553.895l2 1A1 1 0 0 0 14 21v-7a2 2 0 0 1 .517-1.341L21.74 4.67A1 1 0 0 0 21 3H3a1 1 0 0 0-.742 1.67l7.225 7.989A2 2 0 0 1 10 14z" },
  ],
  "funnel-x": [
    { d: "M12.531 3H3a1 1 0 0 0-.742 1.67l7.225 7.989A2 2 0 0 1 10 14v6a1 1 0 0 0 .553.895l2 1A1 1 0 0 0 14 21v-7a2 2 0 0 1 .517-1.341l.427-.473" },
    { d: "m16.5 3.5 5 5" },
    { d: "m21.5 3.5-5 5" },
  ],
  eye: [
    { d: "M2.062 12.348a1 1 0 0 1 0-.696 10.75 10.75 0 0 1 19.876 0 1 1 0 0 1 0 .696 10.75 10.75 0 0 1-19.876 0" },
    { cx: "12", cy: "12", r: "3" },
  ],
  mic: [
    { x: "9", y: "2", width: "6", height: "12", rx: "3" },
    { d: "M5 10a7 7 0 0 0 14 0M12 17v5M8 22h8" },
  ],
  "chevron-down": [
    { d: "m6 9 6 6 6-6" },
  ],
  "arrow-left-from-line": [
    { d: "m9 6-6 6 6 6" },
    { d: "M3 12h14" },
    { d: "M21 19V5" },
  ],
  "arrow-right-from-line": [
    { d: "M3 5v14" },
    { d: "M21 12H7" },
    { d: "m15 18 6-6-6-6" },
  ],
  maximize: [
    { d: "M15 3h6v6" },
    { d: "m21 3-7 7" },
    { d: "m3 21 7-7" },
    { d: "M9 21H3v-6" },
  ],
  restore: [
    { d: "M14 10 21 3" },
    { d: "M20 10h-6V4" },
    { d: "m3 21 7-7" },
    { d: "M4 14h6v6" },
  ],
  x: [
    { d: "M18 6 6 18" },
    { d: "m6 6 12 12" },
  ],
  pencil: [
    { d: "M17 3a2.85 2.83 0 1 1 4 4L7.5 20.5 2 22l1.5-5.5Z" },
  ],
  check: [
    { d: "M20 6 9 17l-5-5" },
  ],
  copy: [
    { width: "14", height: "14", x: "8", y: "8", rx: "2", ry: "2" },
    { d: "M4 16c-1.1 0-2-.9-2-2V4c0-1.1.9-2 2-2h10c1.1 0 2 .9 2 2" },
  ],
  trash: [
    { d: "M3 6h18" },
    { d: "M19 6v14c0 1-1 2-2 2H7c-1 0-2-1-2-2V6" },
    { d: "M8 6V4c0-1 1-2 2-2h4c1 0 2 1 2 2v2" },
  ],
  plus: [
    { d: "M5 12h14" },
    { d: "M12 5v14" },
  ],
  refresh: [
    { d: "M3 12a9 9 0 0 1 9-9 9.75 9.75 0 0 1 6.74 2.74L21 8" },
    { d: "M21 3v5h-5" },
    { d: "M21 12a9 9 0 0 1-9 9 9.75 9.75 0 0 1-6.74-2.74L3 16" },
    { d: "M8 16H3v5" },
  ],
  "external-link": [
    { d: "M15 3h6v6" },
    { d: "M10 14 21 3" },
    { d: "M18 13v6a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2V8a2 2 0 0 1 2-2h6" },
  ],
  menu: [
    { d: "M4 5h16" },
    { d: "M4 12h16" },
    { d: "M4 19h16" },
  ],
  // Shared with the GPUI IconName: one vocabulary of glyphs on both renderers.
  send: [
    { d: "M14.536 21.686a.5.5 0 0 0 .937-.024l6.5-19a.496.496 0 0 0-.635-.635l-19 6.5a.5.5 0 0 0-.024.937l7.93 3.18a2 2 0 0 1 1.112 1.11z" },
    { d: "m21.854 2.147-10.94 10.939" },
  ],
  home: [
    { d: "M15 21v-8a1 1 0 0 0-1-1h-4a1 1 0 0 0-1 1v8" },
    { d: "M3 10a2 2 0 0 1 .709-1.528l7-6a2 2 0 0 1 2.582 0l7 6A2 2 0 0 1 21 10v9a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2z" },
  ],
  folder: [
    { d: "M20 20a2 2 0 0 0 2-2V8a2 2 0 0 0-2-2h-7.9a2 2 0 0 1-1.69-.9L9.6 3.9A2 2 0 0 0 7.93 3H4a2 2 0 0 0-2 2v13a2 2 0 0 0 2 2Z" },
  ],
  settings: [
    { d: "M9.671 4.136a2.34 2.34 0 0 1 4.659 0 2.34 2.34 0 0 0 3.319 1.915 2.34 2.34 0 0 1 2.33 4.033 2.34 2.34 0 0 0 0 3.831 2.34 2.34 0 0 1-2.33 4.033 2.34 2.34 0 0 0-3.319 1.915 2.34 2.34 0 0 1-4.659 0 2.34 2.34 0 0 0-3.32-1.915 2.34 2.34 0 0 1-2.33-4.033 2.34 2.34 0 0 0 0-3.831A2.34 2.34 0 0 1 6.35 6.051a2.34 2.34 0 0 0 3.319-1.915" },
    { cx: "12", cy: "12", r: "3" },
  ],
  "chevron-left": [
    { d: "m15 18-6-6 6-6" },
  ],
  "chevron-right": [
    { d: "m9 18 6-6-6-6" },
  ],
  "chevron-up": [
    { d: "m18 15-6-6-6 6" },
  ],
  code: [
    { d: "m16 18 6-6-6-6" },
    { d: "m8 6-6 6 6 6" },
  ],
  database: [
    { d: "M3 5a9 3 0 1 0 18 0a9 3 0 1 0 -18 0" },
    { d: "M3 5V19A9 3 0 0 0 21 19V5" },
    { d: "M3 12A9 3 0 0 0 21 12" },
  ],
  play: [
    { d: "M5 5a2 2 0 0 1 3.008-1.728l11.997 6.998a2 2 0 0 1 .003 3.458l-12 7A2 2 0 0 1 5 19z" },
  ],
  plug: [
    { d: "M12 22v-5" },
    { d: "M15 8V2" },
    { d: "M17 8a1 1 0 0 1 1 1v4a4 4 0 0 1-4 4h-4a4 4 0 0 1-4-4V9a1 1 0 0 1 1-1z" },
    { d: "M9 8V2" },
  ],
  loader: [
    { d: "M12 2v4" },
    { d: "m16.2 7.8 2.9-2.9" },
    { d: "M18 12h4" },
    { d: "m16.2 16.2 2.9 2.9" },
    { d: "M12 18v4" },
    { d: "m4.9 19.1 2.9-2.9" },
    { d: "M2 12h4" },
    { d: "m4.9 4.9 2.9 2.9" },
  ],
  "sliders-horizontal": [
    { d: "M10 5H3" },
    { d: "M12 19H3" },
    { d: "M14 3v4" },
    { d: "M16 17v4" },
    { d: "M21 12h-9" },
    { d: "M21 19h-5" },
    { d: "M21 5h-7" },
    { d: "M8 10v4" },
    { d: "M8 12H3" },
  ],
  info: [
    { cx: "12", cy: "12", r: "10" },
    { d: "M12 16v-4" },
    { d: "M12 8h.01" },
  ],
  "triangle-alert": [
    { d: "m21.73 18-8-14a2 2 0 0 0-3.48 0l-8 14A2 2 0 0 0 4 21h16a2 2 0 0 0 1.73-3" },
    { d: "M12 9v4" },
    { d: "M12 17h.01" },
  ],
  "circle-alert": [
    { cx: "12", cy: "12", r: "10" },
    { d: "M12 8v4" },
    { d: "M12 16h.01" },
  ],
  star: [
    { d: "M11.525 2.295a.53.53 0 0 1 .95 0l2.31 4.679a2.123 2.123 0 0 0 1.595 1.16l5.166.756a.53.53 0 0 1 .294.904l-3.736 3.638a2.123 2.123 0 0 0-.611 1.878l.882 5.14a.53.53 0 0 1-.771.56l-4.618-2.428a2.122 2.122 0 0 0-1.973 0L6.396 21.01a.53.53 0 0 1-.77-.56l.881-5.139a2.122 2.122 0 0 0-.611-1.879L2.16 9.795a.53.53 0 0 1 .294-.906l5.165-.755a2.122 2.122 0 0 0 1.597-1.16z" },
  ],
  // The same outline, painted in the stroke's ink: a Rating's chosen stop.
  "star-filled": [
    { d: "M11.525 2.295a.53.53 0 0 1 .95 0l2.31 4.679a2.123 2.123 0 0 0 1.595 1.16l5.166.756a.53.53 0 0 1 .294.904l-3.736 3.638a2.123 2.123 0 0 0-.611 1.878l.882 5.14a.53.53 0 0 1-.771.56l-4.618-2.428a2.122 2.122 0 0 0-1.973 0L6.396 21.01a.53.53 0 0 1-.77-.56l.881-5.139a2.122 2.122 0 0 0-.611-1.879L2.16 9.795a.53.53 0 0 1 .294-.906l5.165-.755a2.122 2.122 0 0 0 1.597-1.16z", fill: "currentColor" },
  ],
  ellipsis: [
    { cx: "12", cy: "12", r: "1" },
    { cx: "19", cy: "12", r: "1" },
    { cx: "5", cy: "12", r: "1" },
  ],
  "grip-vertical": [
    { cx: "9", cy: "12", r: "1" },
    { cx: "9", cy: "5", r: "1" },
    { cx: "9", cy: "19", r: "1" },
    { cx: "15", cy: "12", r: "1" },
    { cx: "15", cy: "5", r: "1" },
    { cx: "15", cy: "19", r: "1" },
  ],
  "arrow-right": [
    { d: "M5 12h14" },
    { d: "m12 5 7 7-7 7" },
  ],
  "arrow-up": [
    { d: "m5 12 7-7 7 7" },
    { d: "M12 19V5" },
  ],
  "arrow-down": [
    { d: "M12 5v14" },
    { d: "m19 12-7 7-7-7" },
  ],
};
