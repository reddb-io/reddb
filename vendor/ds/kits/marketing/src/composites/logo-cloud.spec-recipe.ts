// Generated from packages/catalogue/specs/marketing/logo-cloud.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const logoCloudSpec = tv({
  slots: {
    root: "gap-[var(--reddb-spatial-gap-lg)]",
    item: "min-w-0",
    target: "flex items-center justify-center py-[var(--reddb-spatial-inset-md)] w-full h-full rounded-md text-foreground",
    mark: "flex items-center justify-center",
  },
  variants: {
    size: {
      xs: {
        root: "gap-[var(--reddb-spatial-gap-md)]",
        target: "py-[var(--reddb-spatial-inset-sm)]",
      },
      sm: {
        target: "py-[var(--reddb-spatial-inset-sm)]",
      },
      md: {},
      lg: {
        root: "gap-[var(--reddb-spatial-layout-gap-sm)]",
        target: "py-[var(--reddb-spatial-inset-lg)]",
      },
    },
  },
  defaultVariants: {
    size: "md",
  },
});

export type LogoCloudSpecVariants = VariantProps<typeof logoCloudSpec>;

export const LOGO_CLOUD_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
