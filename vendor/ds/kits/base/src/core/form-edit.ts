/** Portable form-level edit orchestration shared across Svelte, React, and GPUI adapters. */

export type FormEditMode = "field" | "form";
export type FormActionsAlign = "start" | "end";
export type FormMeasure = "full" | "prose" | "content";

export interface FormFieldHandle {
  readonly id: string;
  readonly isDirty: () => boolean;
  /** Runs field validation, surfaces any error, and returns the error message (empty string when valid). */
  readonly validate: () => string;
  /** Focuses this field's editor control when validation fails. */
  readonly focus: () => void;
  /** Commits the field's current draft value to its caller-owned value. */
  readonly commit: () => void;
  /** Discards any unsaved draft and clears validation errors. */
  readonly reset: () => void;
}

/** Surface all draft errors first. Native constraints still guard the rest of the form. */
export function validateEditBatch(fields: Iterable<FormFieldHandle>, form?: HTMLFormElement): boolean {
  let firstInvalid: FormFieldHandle | undefined;
  for (const field of fields) {
    if (field.validate() && !firstInvalid) firstInvalid = field;
  }
  if (firstInvalid) {
    firstInvalid.focus();
    return false;
  }
  return form?.reportValidity() ?? true;
}

export interface FormEditContext {
  readonly getMode: () => FormEditMode;
  readonly getEditing: () => boolean;
  readonly getSaving: () => boolean;
  readonly register: (handle: FormFieldHandle) => () => void;
  readonly notifyDraftChange: () => void;
}

export function defaultEditStatus(count: number): string {
  if (!count) return "Editing form · Esc to cancel";
  return count + (count === 1 ? " unsaved change" : " unsaved changes");
}

export interface FormEditContract {
  /**
   * Editing scope for descendant `InlineEdit` controls:
   * - `"field"`: each field edits and persists independently on click.
   * - `"form"`: the entire form starts closed in reading mode and unlocks all editable fields together with one Save/Cancel bar.
   */
  editMode?: FormEditMode;
  /** Controlled editing state when `editMode="form"`. */
  editing?: boolean;
  /** Initial uncontrolled editing state when `editMode="form"`. Defaults to `false`. */
  defaultEditing?: boolean;
  /** Show the built-in form-level Edit / Save / Cancel action bar when `editMode="form"`. Defaults to `true`. */
  showActions?: boolean;
  /** Horizontal alignment of the built-in form-level action buttons (`"start"` or `"end"`). Defaults to `"end"`. */
  actionsAlign?: FormActionsAlign;
  /**
   * Constrains the field stack width (`"full"`, `"prose"` 65ch, or `"content"` 48rem)
   * while keeping the form-level action bar spanning the full width of the form/Card.
   * Defaults to `"full"`.
   */
  measure?: FormMeasure;
  /** Draws hairline separators and Density-scaled vertical row padding between direct field rows. Defaults to `false`. */
  dividers?: boolean;
  /** Localizes the batch editing status. Receives zero before any draft changes. */
  formatEditStatus?: (dirtyCount: number) => string;
  /** Label for the form-level Edit button. Defaults to `"Edit"`. */
  editLabel?: string;
  /** Label for the form-level Save button. Defaults to `"Save changes"`. */
  saveLabel?: string;
  /** Label for the form-level Cancel button. Defaults to `"Cancel"`. */
  cancelLabel?: string;
  /** Message displayed temporarily after a batch save succeeds. Defaults to `"Saved"`. */
  savedLabel?: string;
  /** Error message shown if `onconfirm` / `onConfirm` rejects. */
  saveErrorMessage?: string;
}

export const FORM_EDIT_CONTEXT_KEY = Symbol("reddb:form-edit-context");
