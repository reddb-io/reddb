import { getContext, setContext } from "svelte";
import { FORM_EDIT_CONTEXT_KEY, type FormEditContext } from "./core/form-edit";

export function setFormEditContext(context: FormEditContext): void {
  setContext(FORM_EDIT_CONTEXT_KEY, context);
}

export function getFormEditContext(): FormEditContext | undefined {
  return getContext<FormEditContext | undefined>(FORM_EDIT_CONTEXT_KEY);
}
