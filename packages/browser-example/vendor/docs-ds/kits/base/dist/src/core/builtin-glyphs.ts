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
  | { d: string }
  | { cx: string; cy: string; r: string }
  | { x: string; y: string; width: string; height: string; rx: string; ry?: string };

/** Renderer-independent Lucide geometry on the 24-unit viewBox. */
export const BUILTIN_GLYPHS: Readonly<Record<BuiltinIconName, readonly GlyphNode[]>> = {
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
};
