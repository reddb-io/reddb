// Generated from packages/catalogue/specs/base/dropdown-menu.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const dropdownMenuSpec = tv(
  {
    slots: {
      content: "p-[var(--reddb-spatial-inset-sm)]",
      item: "flex flex-row items-center w-full rounded-md text-foreground text-label font-regular",
    },
    variants: {
      size: {
        xs: {
          item: "px-[var(--reddb-spatial-gap-md)] min-h-[var(--reddb-spatial-control-height-xs)] text-caption",
        },
        sm: {
          item: "px-[var(--reddb-spatial-inset-sm)] min-h-[var(--reddb-spatial-control-height-sm)]",
        },
        md: {
          item: "px-[var(--reddb-spatial-inset-md)] min-h-[var(--reddb-spatial-control-height-md)]",
        },
        lg: {
          item: "px-[var(--reddb-spatial-inset-lg)] min-h-[var(--reddb-spatial-control-height-lg)]",
        },
      },
    },
    defaultVariants: {
      size: "md",
    },
  },
  typeRoleMerge,
);

export type DropdownMenuSpecVariants = VariantProps<typeof dropdownMenuSpec>;

export const DROPDOWN_MENU_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
