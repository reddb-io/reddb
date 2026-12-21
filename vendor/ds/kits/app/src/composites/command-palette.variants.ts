import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { typeRoleMerge } from "@reddb-io/design-system/base/recipes";
import { COMMAND_PALETTE_SPEC_SIZE_OPTIONS, commandPaletteSpec } from "./command-palette.spec-recipe";

/**
 * Token-only layout around the canonical Popover and Combobox appearances. The
 * CommandPalette Spec owns each group's rhythm, the heading's ink and inset,
 * and each command row's line, type role and four sizes; the slots here add
 * the surface's width and inset, the list's scroll and the highlighted row's
 * description ink.
 */
export const commandPalette = tv({
  extend: commandPaletteSpec,
  slots: {
    root: "isolate min-w-0 text-foreground",
    content: [
      "w-[min(32rem,calc(100vw-2rem))]",
      "p-[var(--reddb-spatial-inset-md)]",
    ].join(" "),
    search: "min-w-0",
    list: "mt-[var(--reddb-spatial-gap-sm)] max-h-[50dvh] overflow-y-auto",
    identity: "text-start",
    description: "wrap-break-word group-data-[highlighted]/command:text-foreground",
  },
}, typeRoleMerge);

export type CommandPaletteVariants = VariantProps<typeof commandPalette>;
/** A command row's size, relative to Density: `md` is the default. */
export type CommandPaletteSize = NonNullable<CommandPaletteVariants["size"]>;
/** Every CommandPalette size, smallest first. */
export const COMMAND_PALETTE_SIZES = COMMAND_PALETTE_SPEC_SIZE_OPTIONS;
