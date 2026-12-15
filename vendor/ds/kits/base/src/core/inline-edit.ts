import type { SelectOption } from "./choices";

/** Selectable option used when control is a searchable select. */
export type InlineEditOption = Readonly<SelectOption>;

export type InlineEditPresentation = "text" | "input" | "field";
export type InlineEditLayout = "stacked" | "row";
export type InlineEditControl = "input" | "textarea" | "select";
export type InlineEditActionStyle = "text" | "icons";

/** Portable field semantics shared by the native InlineEdit adapters. */
export interface InlineEditContract {
  /** Visible field name, also used to name its edit and input controls. */
  label: string;
  /** Optional short description shown beside or below the label in settings forms. */
  description?: string;
  /**
   * Read layout:
   * - `"text"` (default): compact inline text with an explicit Edit button.
   * - `"input"`: full-width saved value with a persistent status line.
   * - `"field"`: click-to-edit closed form field that reveals a subtle hover surface and pencil icon, opening inline on click without layout jump.
   */
  presentation?: InlineEditPresentation;
  /** Arrangement of label/description vs value (`"stacked"` or 2-column `"row"` for settings panels). Defaults to `"stacked"`. */
  layout?: InlineEditLayout;
  /** Editor control rendered while editing (`"input"`, `"textarea"`, or `"select"`). Defaults to `"input"`. */
  control?: InlineEditControl;
  /** Options offered when `control="select"`. */
  options?: readonly InlineEditOption[];
  /** Search hint passed to the picker when control is a select. */
  searchPlaceholder?: string;
  /** Message shown when no option matches the search. */
  emptyText?: string;
  /** Optional unit suffix displayed next to the committed value (e.g. `"ms"`, `"GB"`, `"days"`). */
  suffix?: string;
  /** Visible textarea rows when `control="textarea"`. Defaults to `3`. */
  rows?: number;
  /** Whether clicking directly on the closed value opens the editor. Always enabled for `presentation="field"`. */
  activateOnClick?: boolean;
  /** Commits changed drafts when focus leaves the editor and its picker. Keeps focus on the next field. Defaults to `false`. */
  saveOnBlur?: boolean;
  /** Whether the edit action is always visible or revealed by hover/focus. Touch always shows it. */
  editVisibility?: "always" | "hover";
  /** Caller-supplied provenance, such as API, imported file or organization defaults. Never inferred. */
  sourceLabel?: string;
  /** Visible committed-state label in input/field presentation. Defaults to Saved. */
  savedLabel?: string;
  /** Native string input type while editing. Password values are masked in the read view. Defaults to text. */
  inputType?: "text" | "password" | "email" | "url" | "tel" | "number";
  /** Committed text. Draft keystrokes never change this value. */
  value: string;
  /** Whether the draft editor is open; caller-owned in controlled React use. */
  editing?: boolean;
  /** Initial uncontrolled editor state; later changes do not replace the user's choice. */
  defaultEditing?: boolean;
  /** Optional application validation; return an error to retain the draft. */
  validate?: (value: string) => string | undefined;
  /** Prevents opening or submitting the editor. */
  disabled?: boolean;
  /** Requires at least one non-whitespace character. Defaults to true. */
  required?: boolean;
  /** Optional maximum number of characters accepted by the native input. */
  maxlength?: number;
  /** Visible text when the committed value is empty. */
  emptyLabel?: string;
  /** Label of the action that opens the editor. */
  editLabel?: string;
  /** Label of the action that persists the draft. */
  saveLabel?: string;
  /** Label of the action that discards the draft. */
  cancelLabel?: string;
  /** Style of the editor's confirmation actions: `"text"` (`Save` / `Cancel`) or compact `"icons"` (`✓` / `×`, plus `🗑` when `clearable`). Defaults to `"text"`. */
  actionStyle?: InlineEditActionStyle;
  /** Adds a 3rd clear/trash action while editing to delete the value and leave the field blank. Defaults to `false`. */
  clearable?: boolean;
  /** Accessible label (and text label when `actionStyle="text"`) for the clear/delete action. Defaults to `"Clear"`. */
  clearLabel?: string;
  /** Validation message for a required empty draft. */
  requiredMessage?: string;
  /** Shown for a saved selection or draft whose option is missing or disabled. */
  unavailableMessage?: string;
  /** Message announced when persistence rejects. */
  saveErrorMessage?: string;
}

export interface InlineEditState { draft: string; error: string; saving: boolean }
interface DraftRules extends Pick<InlineEditContract, "control" | "options" | "unavailableMessage" | "validate"> {
  required: boolean;
  requiredMessage: string;
}

function availableOption(value: string, options: readonly InlineEditOption[] | undefined) {
  return options?.find(option => option.value === value && !option.disabled);
}

/** Validate against the current choices, independent of the native select's fallback value. */
export function inlineEditDraftError(value: string, rules: DraftRules): string {
  if (rules.required && inlineEditEmpty(value)) return rules.requiredMessage;
  if (rules.control === "select" && !inlineEditEmpty(value) && !availableOption(value, rules.options)) {
    return rules.unavailableMessage || "Option unavailable.";
  }
  return rules.validate?.(value) ?? "";
}

export interface InlineEditSaveOptions extends DraftRules {
  saveErrorMessage: string;
  confirm?: (value: string) => void | Promise<void>;
}
export type InlineEditResult = { status: "committed"; value: string } | { status: "invalid" | "failed" | "busy" | "stale" };

/** A draft transaction; invalidated confirmations cannot commit a later editing session. */
export function createInlineEditSession(value: string, changed: (state: InlineEditState) => void) {
  let state: InlineEditState = { draft: value, error: "", saving: false };
  let generation = 0;
  const publish = (next: InlineEditState) => { state = next; changed(state); };
  return {
    get state() { return state; },
    invalidate() { generation++; },
    reset(value: string) { generation++; publish({ draft: value, error: "", saving: false }); },
    change(draft: string) { if (!state.saving) publish({ ...state, draft, error: "" }); },
    async save(options: InlineEditSaveOptions): Promise<InlineEditResult> {
      if (state.saving) return { status: "busy" };
      const candidate = state.draft;
      const error = inlineEditDraftError(candidate, options);
      if (error) { publish({ ...state, error }); return { status: "invalid" }; }
      const ticket = ++generation;
      publish({ ...state, saving: true, error: "" });
      try { await options.confirm?.(candidate); }
      catch {
        if (ticket !== generation) return { status: "stale" };
        publish({ ...state, error: options.saveErrorMessage, saving: false });
        return { status: "failed" };
      }
      if (ticket !== generation) return { status: "stale" };
      publish({ ...state, saving: false });
      return { status: "committed", value: candidate };
    },
    async clear(options: Pick<InlineEditSaveOptions, "saveErrorMessage" | "confirm">): Promise<InlineEditResult> {
      if (state.saving) return { status: "busy" };
      const ticket = ++generation;
      publish({ ...state, saving: true, error: "" });
      try { await options.confirm?.(""); }
      catch {
        if (ticket !== generation) return { status: "stale" };
        publish({ ...state, saving: false, error: options.saveErrorMessage });
        return { status: "failed" };
      }
      if (ticket !== generation) return { status: "stale" };
      publish({ draft: "", saving: false, error: "" });
      return { status: "committed", value: "" };
    },
  };
}

/** Whitespace has the same empty state in read mode and required validation. */
export function inlineEditEmpty(value: string): boolean {
  return !value.trim();
}

/** Read mode is selectable text; password values never enter the read DOM. */
export function inlineEditReadValue(
  value: string,
  inputType: InlineEditContract["inputType"],
  emptyLabel: string,
  options?: readonly InlineEditOption[],
  unavailableMessage?: string,
): string {
  if (inlineEditEmpty(value)) return emptyLabel;
  if (inputType === "password") return "••••••••";
  if (options) return availableOption(value, options)?.label ?? (unavailableMessage || "Option unavailable.");
  return value;
}
