import { tv } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const inlineEdit = tv({
  slots: {
    root: "group/inline-edit flex min-w-0 flex-col gap-[var(--reddb-spatial-gap-sm)] text-foreground",
    // Only the row layout renders this: it lays out label and value against the component's own width.
    columns: "grid min-w-0 grid-cols-1 gap-[var(--reddb-spatial-gap-sm)] @lg/inline-edit:grid-cols-[minmax(11rem,16rem)_minmax(0,1fr)] @lg/inline-edit:items-start @lg/inline-edit:gap-[var(--reddb-spatial-gap-lg)]",
    meta: "flex min-w-0 flex-col gap-[var(--reddb-spatial-gap-sm)]",
    label: "text-caption text-ink-muted",
    description: "m-0 text-caption text-ink-muted",
    controlColumn: "flex min-w-0 flex-col gap-[var(--reddb-spatial-gap-sm)]",
    row: "flex min-w-0 flex-wrap items-center gap-[var(--reddb-spatial-gap-sm)]",
    // The field's 12ch flex basis is for horizontal rows. Let textarea rows set their own height.
    rowMultiline: "grid min-w-0 grid-cols-1 gap-[var(--reddb-spatial-gap-sm)]",
    multilineActions: "flex items-center justify-end gap-[var(--reddb-spatial-gap-sm)]",
    value: "min-w-0 wrap-break-word",
    field: "relative min-w-0 flex-1 basis-[12ch]",
    input: "min-w-0 w-full",
    icon: "pointer-events-none inline-flex shrink-0 items-center text-ink-muted",
    inputIcon: "pointer-events-none absolute inset-y-0 start-0 inline-flex w-[var(--reddb-spatial-control-height-md)] items-center justify-center text-ink-muted",
    readText: "min-w-0 select-text wrap-anywhere",
    status: "m-0 wrap-break-word text-caption text-ink-muted",
    edit: "shrink-0",
    error: "m-0 text-caption text-feedback-danger-foreground",
    fieldTrigger: "group/trigger -mx-[var(--reddb-spatial-inset-sm)] flex min-h-[var(--reddb-spatial-control-height-md)] w-[calc(100%+var(--reddb-spatial-inset-sm)*2)] min-w-0 cursor-pointer items-center justify-between gap-[var(--reddb-spatial-gap-md)] rounded-md border border-transparent px-[var(--reddb-spatial-inset-sm)] py-[var(--reddb-spatial-gap-sm)] text-left text-body hover:border-muted",
    fieldStatic: "flex min-h-[var(--reddb-spatial-control-height-md)] w-full min-w-0 items-center justify-between gap-[var(--reddb-spatial-gap-md)] rounded-md border border-transparent px-0 py-[var(--reddb-spatial-gap-sm)] text-left text-body text-foreground",
    fieldValue: "flex min-w-0 flex-1 items-center gap-[var(--reddb-spatial-gap-sm)]",
    fieldTrailing: "inline-flex shrink-0 items-center gap-[var(--reddb-spatial-gap-sm)]",
    suffix: "shrink-0 font-code text-caption text-ink-muted",
    inputSuffix: "pointer-events-none absolute inset-y-0 end-[var(--reddb-spatial-inset-sm)] inline-flex items-center font-code text-caption text-ink-muted",
    savedBadge: "inline-flex shrink-0 items-center gap-[var(--reddb-spatial-gap-sm)] rounded-sm bg-feedback-success-surface px-[var(--reddb-spatial-inset-sm)] py-0.5 font-code text-caption font-medium text-feedback-success-foreground",
    pencil: "shrink-0 text-ink-muted transition-opacity duration-[var(--reddb-motion-press-duration)] ease-[var(--reddb-easing-spring)] group-hover/inline-edit:text-foreground",
    iconActions: "inline-flex shrink-0 items-center gap-[var(--reddb-spatial-gap-sm)]",
    iconActionBtn: "px-0 w-[var(--reddb-spatial-control-height-sm)]",
    iconActionClear: "px-0 w-[var(--reddb-spatial-control-height-sm)] text-ink-muted hover:text-feedback-danger-foreground",
    actionIcon: "shrink-0",
  },
  variants: {
    presentation: {
      text: { value: "inline-flex items-center gap-[var(--reddb-spatial-gap-sm)] text-body font-medium" },
      input: { value: "flex min-h-[var(--reddb-spatial-control-height-md)] flex-1 basis-[12ch] items-center gap-[var(--reddb-spatial-gap-sm)] text-editable-md" },
      field: {
        label: "text-caption font-medium text-ink-muted",
        value: "flex min-w-0 flex-1 items-center gap-[var(--reddb-spatial-gap-sm)] text-body",
      },
    },
    layout: {
      stacked: {},
      // The label moves beside the value when the row itself is wide enough,
      // so the same row works in a page, a narrow panel and a dialog.
      row: {
        root: "@container/inline-edit w-full",
        meta: "@lg/inline-edit:pt-[var(--reddb-spatial-gap-sm)]",
      },
    },
    empty: {
      true: { readText: "text-caption text-ink-muted" },
      false: {},
    },
    withIcon: {
      true: { input: "ps-[var(--reddb-spatial-control-height-md)]" },
    },
    withSuffix: {
      true: { input: "pe-14" },
    },
    editVisibility: {
      always: {
        edit: "",
        pencil: "opacity-45 group-hover/inline-edit:opacity-100 group-focus-within/inline-edit:opacity-100",
      },
      hover: {
        edit: "transition-opacity duration-[var(--reddb-motion-press-duration)] ease-[var(--reddb-easing-spring)] [@media(hover:hover)_and_(pointer:fine)]:opacity-0 group-hover/inline-edit:opacity-100 group-focus-within/inline-edit:opacity-100",
        pencil: "[@media(hover:hover)_and_(pointer:fine)]:opacity-0 group-hover/inline-edit:opacity-100 group-focus-within/inline-edit:opacity-100",
      },
    },
  },
  compoundVariants: [
    {
      presentation: "field",
      layout: "row",
      class: {
        label: "text-label font-medium text-foreground",
      },
    },
    {
      presentation: "field",
      empty: true,
      class: {
        fieldTrigger:
          "border-dashed border-muted hover:border-solid",
        pencil: "opacity-50 group-hover/inline-edit:opacity-100",
      },
    },
  ],
  defaultVariants: { editVisibility: "always", presentation: "text", layout: "stacked", empty: false },
}, typeRoleMerge);
