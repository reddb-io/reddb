// Generated from packages/catalogue/specs/base/number-ticker.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "./tv";

export const numberTickerSpec = tv({
  base: "numeric",
  variants: {
    family: {
      code: "font-code",
      inherit: "",
    },
  },
  defaultVariants: {
    family: "code",
  },
});

export type NumberTickerSpecVariants = VariantProps<typeof numberTickerSpec>;

export const NUMBER_TICKER_SPEC_FAMILY_OPTIONS = ["code", "inherit"] as const;
