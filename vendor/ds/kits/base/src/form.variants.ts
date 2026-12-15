// Form's public scaffold seam. The Form owns the rhythm between its own rows —
// fields, groups and the action row — and draws it from the Density layout
// tier (ADR 0024): `layout-gap-md`, 16/20/24/40px from tiny to spacious. A
// Field's label sits `gap-sm` from its control, never more than a quarter of
// that, so each label reads with its own control. Local arrangement (columns,
// an inline action row) stays extensible through `class`.
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const form = tv({
  base: "grid gap-[var(--reddb-spatial-layout-gap-md)]",
  variants: {
    dividers: {
      false: "",
      true: "gap-0 divide-y divide-muted/60 [&>*]:py-[var(--reddb-composition-form-row-inset,var(--reddb-spatial-inset-md))] [&>*:first-child]:pt-0",
    },
    editBar: { true: "", false: "" },
  },
  compoundVariants: [
    { dividers: true, editBar: false, class: "[&>*:last-child]:pb-0" },
  ],
  defaultVariants: { dividers: false, editBar: false },
});

export const formFields = tv({
  base: "grid min-w-0 gap-[var(--reddb-spatial-layout-gap-md)]",
  variants: {
    measure: {
      full: "w-full",
      prose: "w-full max-w-[var(--reddb-container-prose)]",
      content: "w-full max-w-[var(--reddb-container-content)]",
    },
    dividers: {
      false: "",
      true: "gap-0 divide-y divide-muted/60 [&>*]:py-[var(--reddb-spatial-inset-md)] [&>*:first-child]:pt-0 [&>*:last-child]:pb-0",
    },
  },
  defaultVariants: { measure: "full", dividers: false },
});

export const formEditBar = tv(
  {
    slots: {
      bar: "[--reddb-composition-form-row-inset:var(--reddb-spatial-inset-sm)] flex w-full flex-wrap items-center justify-between gap-[var(--reddb-spatial-gap-md)] rounded-md border border-muted/60 bg-elevation-sunken-surface/75 px-[var(--reddb-spatial-inset-md)] py-[var(--reddb-spatial-inset-sm)]",
      status: "font-code text-caption text-ink-muted",
      saved: "inline-flex items-center gap-[var(--reddb-spatial-gap-sm)] rounded-sm bg-feedback-success-surface px-[var(--reddb-spatial-inset-sm)] py-0.5 font-code text-caption font-medium text-feedback-success-foreground",
      error: "m-0 text-caption text-feedback-danger-foreground",
      actions: "flex flex-wrap items-center gap-[var(--reddb-spatial-gap-sm)]",
      pencil: "size-3.5 shrink-0",
    },
    variants: {
      actionsAlign: {
        start: {
          bar: "justify-start",
          actions: "order-first",
        },
        end: {
          bar: "justify-between",
          actions: "ms-auto",
        },
      },
    },
    defaultVariants: { actionsAlign: "end" },
  },
  typeRoleMerge,
);

export type FormVariants = VariantProps<typeof form>;
export type FormFieldsVariants = VariantProps<typeof formFields>;
export type FormEditBarVariants = VariantProps<typeof formEditBar>;
