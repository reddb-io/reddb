// Generated from packages/catalogue/specs/base/progress.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "./tv";

export const progressSpec = tv({
  slots: {
    track: "w-full h-[var(--reddb-spatial-gap-md)] rounded-full bg-muted overflow-hidden",
  },
});

export type ProgressSpecVariants = VariantProps<typeof progressSpec>;
