// NumberTicker: a number inside a line of text that counts toward each new
// value. The Spec (packages/catalogue/specs/base/number-ticker.spec.json) sets
// tabular figures, so every digit has one width and the reading never jitters
// while it counts, in the code family or the surrounding text's; GPUI draws the same. This module
// adds the web-only part: the number stays on one line.
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";
import { numberTickerSpec } from "./number-ticker.spec-recipe";

export const numberTicker = tv(
  {
    extend: numberTickerSpec,
    base: "whitespace-nowrap",
  },
  typeRoleMerge,
);

export type NumberTickerVariants = VariantProps<typeof numberTicker>;
