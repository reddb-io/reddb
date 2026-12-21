import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { heroSpec } from "./hero.spec-recipe";

/**
 * The Hero's web appearance over its Spec (hero.spec.json), which owns the
 * block inset, the copy/media gap, the title role per `scale` and the media
 * frame. The web adds what only a document has: the Hero is its own size
 * container, so the media split answers to the Hero's width, not the
 * window's: a Hero in a narrow column or a mockup frame stacks its media
 * exactly as it does on a phone. `3xl` (48rem) and `5xl` (64rem) are the
 * container steps at the lengths of the viewport steps they replace. A
 * `display` Hero fills the first screen.
 */
export const hero = tv(
  {
    extend: heroSpec,
    slots: {
      root: "@container/hero relative isolate",
      background: "absolute inset-0",
      container: "relative",
      layout: "",
      title: "",
      description: "m-0 max-w-prose",
    },
    variants: {
      scale: {
        standard: {},
        headline: { title: "max-w-4xl" },
        display: { root: "min-h-svh", container: "flex min-h-svh items-center", title: "max-w-4xl" },
      },
      mediaSpan: {
        full: { layout: "@3xl/hero:grid-cols-1" },
        half: { layout: "@3xl/hero:grid-cols-2" },
        third: { layout: "@3xl/hero:grid-cols-[minmax(0,2fr)_minmax(0,1fr)]" },
        balanced: { layout: "@5xl/hero:grid-cols-[minmax(0,1fr)_minmax(0,0.86fr)]" },
      },
    },
  },
  typeRoleMerge,
);

export type HeroVariants = VariantProps<typeof hero>;
