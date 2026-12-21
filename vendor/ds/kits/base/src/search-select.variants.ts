import { tv } from "./tv";
import { typeRoleMerge } from "./type-roles";
export { searchChoices as searchSelectOptions } from "./core/choice-search";
export type { SelectOption as SearchSelectOption } from "./core/choices";

export const searchSelect = tv({
  slots: {
    root: "min-w-0",
    row: "relative flex min-w-0 items-center",
    // The value reads in the label role at every size, so the chevron takes the
    // label's glyph too: at `xs` and `sm` the Button step would publish the
    // caption's, and the chevron drew smaller and fainter than at `md`.
    trigger: "min-w-0 flex-1 justify-between bg-background text-start text-label [--reddb-glyph-size:var(--reddb-type-label-glyph-size)] font-sans hover:border-foreground aria-expanded:border-foreground",
    summary: "min-w-0 truncate",
    placeholder: "text-ink-muted",
    chevron: "shrink-0 text-ink-muted transition-[transform,rotate] duration-[var(--reddb-motion-press-duration)] ease-[var(--reddb-easing-spring)]",
    content: "w-[max(20rem,var(--bits-popover-anchor-width))] max-w-[calc(100vw-2*var(--reddb-spatial-inset-md))] max-h-[min(70dvh,var(--bits-popover-content-available-height))] overflow-y-auto min-w-0 p-[var(--reddb-spatial-inset-sm)]",
    search: "sticky top-0 z-[var(--reddb-layer-raised)] mb-[var(--reddb-spatial-gap-sm)]",
    list: "min-w-0",
    item: "group flex min-h-[var(--reddb-spatial-control-height-md)] cursor-default items-center justify-between gap-[var(--reddb-spatial-gap-md)] rounded-md px-[var(--reddb-spatial-inset-sm)] py-[var(--reddb-spatial-inset-sm)] text-body text-foreground transition-[transform,scale] duration-[var(--reddb-motion-press-duration)] ease-[var(--reddb-easing-spring)] active:scale-[var(--reddb-motion-press-scale)] reddb-press-reach data-[highlighted]:bg-state-selected data-[selected]:font-medium data-[disabled]:cursor-not-allowed data-[disabled]:opacity-50",
    option: "min-w-0 wrap-break-word",
    description: "block text-caption font-regular text-ink-muted group-data-[highlighted]:text-foreground",
    empty: "block px-[var(--reddb-spatial-inset-sm)] py-[var(--reddb-spatial-inset-md)] text-body text-ink-muted",
    chips: "m-0 flex list-none flex-wrap gap-[var(--reddb-spatial-gap-sm)] p-0",
    chip: "min-w-0 max-w-full justify-between gap-[var(--reddb-spatial-gap-sm)] rounded-md bg-muted text-foreground",
    clear: "absolute inset-y-0 end-0 w-[var(--reddb-spatial-target-min)] rounded-s-none bg-clip-padding p-0",
  },
  variants: {
    withClear: {
      true: { chevron: "me-[var(--reddb-spatial-target-min)]" },
    },
  },
}, typeRoleMerge);
