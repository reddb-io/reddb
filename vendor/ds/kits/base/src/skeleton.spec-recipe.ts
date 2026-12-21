// Generated from packages/catalogue/specs/base/skeleton.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "./tv";

export const skeletonSpec = tv({
  base: "",
  variants: {
    shape: {
      text: "w-full h-[var(--reddb-spatial-control-height-3xs)] rounded-md bg-muted",
      rectangle: "min-h-[var(--reddb-spatial-control-height-lg)] w-full rounded-md bg-muted",
      circle: "rounded-full bg-muted",
    },
  },
  defaultVariants: {
    shape: "text",
  },
});

export type SkeletonSpecVariants = VariantProps<typeof skeletonSpec>;

export const SKELETON_SPEC_SHAPE_OPTIONS = ["text", "rectangle", "circle"] as const;
