// Generated from packages/catalogue/specs/base/celebration.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "./tv";

export const celebrationSpec = tv({
  slots: {
    root: "inline-flex items-center justify-center",
    overlay: "overflow-visible",
  },
});

export type CelebrationSpecVariants = VariantProps<typeof celebrationSpec>;
