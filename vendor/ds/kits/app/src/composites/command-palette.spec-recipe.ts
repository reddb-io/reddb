// Generated from packages/catalogue/specs/app/command-palette.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const commandPaletteSpec = tv(
  {
    slots: {
      group: "flex flex-col gap-[var(--reddb-spatial-gap-sm)]",
      heading: "py-[var(--reddb-spatial-inset-sm)] text-ink-muted text-caption",
      item: "flex flex-row items-center gap-[var(--reddb-spatial-gap-sm)] w-full rounded-md text-foreground text-label font-regular",
      identity: "flex flex-col min-w-0 flex-1",
      description: "text-ink-muted text-caption",
      keys: "flex flex-row items-center gap-[var(--reddb-spatial-gap-sm)] shrink-0",
    },
    variants: {
      size: {
        xs: {
          item: "px-[var(--reddb-spatial-gap-md)] min-h-[var(--reddb-spatial-control-height-xs)] text-caption",
          heading: "px-[var(--reddb-spatial-gap-md)]",
        },
        sm: {
          item: "px-[var(--reddb-spatial-inset-sm)] min-h-[var(--reddb-spatial-control-height-sm)]",
          heading: "px-[var(--reddb-spatial-inset-sm)]",
        },
        md: {
          item: "px-[var(--reddb-spatial-inset-md)] min-h-[var(--reddb-spatial-control-height-md)]",
          heading: "px-[var(--reddb-spatial-inset-md)]",
        },
        lg: {
          item: "px-[var(--reddb-spatial-inset-lg)] min-h-[var(--reddb-spatial-control-height-lg)]",
          heading: "px-[var(--reddb-spatial-inset-lg)]",
        },
      },
    },
    defaultVariants: {
      size: "md",
    },
  },
  typeRoleMerge,
);

export type CommandPaletteSpecVariants = VariantProps<typeof commandPaletteSpec>;

export const COMMAND_PALETTE_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
