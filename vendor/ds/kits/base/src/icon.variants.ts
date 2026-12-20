// Icon's appearance seam. The Spec owns the glyph's square: a Density icon
// role for a glyph alone in a control, or the surrounding type role's glyph
// size for `text`. The SVG keeps the same length in its width and height
// attributes, so a glyph is sized before any stylesheet loads.
import { iconSpec } from "./icon.spec-recipe";
import { tv, type VariantProps } from "./tv";

export const icon = tv({ extend: iconSpec, base: "" });

export type IconVariants = VariantProps<typeof icon>;
