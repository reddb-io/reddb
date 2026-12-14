// A glyph paired with a label follows the label's type role (ADR 0054): the
// Theme gives every role a glyph size and a gap, so a caption pairs a 12px
// glyph at 4px and running text a 16px glyph at 8px in every direction and at
// every Density. `glyphLabel` sets both as inherited variables on the pair's
// container; `Icon size="text"` reads the size.
//
// Every class is written out in full: Tailwind generates only the classes it
// finds as literal text in the source, so an interpolated name would never
// reach the stylesheet.
import { tv, type VariantProps } from "tailwind-variants";

export const glyphLabel = tv({
  base: "inline-flex min-w-0 items-center gap-[var(--reddb-glyph-gap)]",
  variants: {
    role: {
      display: "[--reddb-glyph-size:var(--reddb-type-display-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-display-glyph-gap)]",
      title: "[--reddb-glyph-size:var(--reddb-type-title-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-title-glyph-gap)]",
      heading: "[--reddb-glyph-size:var(--reddb-type-heading-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-heading-glyph-gap)]",
      body: "[--reddb-glyph-size:var(--reddb-type-body-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-body-glyph-gap)]",
      label: "[--reddb-glyph-size:var(--reddb-type-label-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-label-glyph-gap)]",
      code: "[--reddb-glyph-size:var(--reddb-type-code-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-code-glyph-gap)]",
      caption: "[--reddb-glyph-size:var(--reddb-type-caption-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-caption-glyph-gap)]",
      eyebrow: "[--reddb-glyph-size:var(--reddb-type-eyebrow-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-eyebrow-glyph-gap)]",
    },
  },
  defaultVariants: { role: "label" },
});

export type GlyphLabelVariants = VariantProps<typeof glyphLabel>;
export type GlyphRole = NonNullable<GlyphLabelVariants["role"]>;
export const GLYPH_ROLES = ["display", "title", "heading", "body", "label", "code", "caption", "eyebrow"] as const satisfies readonly GlyphRole[];
