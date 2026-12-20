// Generated from packages/catalogue/specs/base/slider.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const sliderSpec = tv(
  {
    slots: {
      rail: "w-full h-[var(--reddb-spatial-gap-md)] rounded-full bg-muted",
      fill: "h-full rounded-full bg-primary",
      thumb: "size-[var(--reddb-spatial-icon-size-md)] rounded-full bg-primary",
      output: "text-ink-muted text-label font-regular numeric",
    },
  },
  typeRoleMerge,
);

export type SliderSpecVariants = VariantProps<typeof sliderSpec>;
