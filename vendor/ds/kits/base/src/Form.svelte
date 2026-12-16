<!-- Native submission scaffold; supports optional form-level batch editing (`editMode="form"`) with descendant `InlineEdit` fields. -->
<script lang="ts">
  import { CONTROL_SIZE_CONTEXT } from "./core/control-size";
  import { setContext, untrack, type Snippet } from "svelte";
  import type { HTMLFormAttributes } from "svelte/elements";
  import Button from "./Button.svelte";
  import { form, formEditBar, formFields } from "./form.variants";
  import { setFormEditContext } from "./form-edit-context";
  import { defaultEditStatus, validateEditBatch, type FormEditContract, type FormFieldHandle } from "./core/form-edit";

  interface Props extends Omit<HTMLFormAttributes, "children" | "class">, FormEditContract {
    /** The native form element for FormData or imperative submission. */
    ref?: HTMLFormElement;
    /** Reports changes to form-level editing state when `editMode="form"`. */
    oneditingchange?: (editing: boolean) => void;
    /** Reports whether form-level batch persistence is currently in flight. */
    onsavingchange?: (saving: boolean) => void;
    /** Optional async persistence hook invoked after all child fields validate in `editMode="form"`. */
    onconfirm?: () => void | Promise<void>;
    /** Extra classes for a consumer's local arrangement. */
    class?: string;
    /** The fields, actions and other content that make up the form. */
    children?: Snippet;
  }

  let {
    ref = $bindable(),
    editMode,
    editing = $bindable(),
    defaultEditing = false,
    oneditingchange,
    onsavingchange,
    onconfirm,
    showActions = true,
    actionsAlign = "end",
    measure = "full",
    dividers = false,
    formatEditStatus = defaultEditStatus,
    editLabel = "Edit",
    saveLabel = "Save changes",
    cancelLabel = "Cancel",
    savedLabel = "Saved",
    saveErrorMessage = "Could not save changes. Try again.",
    onsubmit,
    onkeydown,
    class: className,
    children,
    ...rest
  }: Props = $props();

  let localEditing = $state(untrack(() => defaultEditing));
  const active = $derived(editing ?? localEditing);
  let saving = $state(false);
  let formError = $state("");
  let justSaved = $state(false);
  let dirtyVersion = $state(0);
  let savedTimer: number | undefined;
  const fields = new Map<string, FormFieldHandle>();
  const barStyles = $derived(formEditBar({ actionsAlign }));
  const fieldsClass = $derived(formFields({ measure, dividers }));

  const dirtyCount = $derived.by(() => {
    void dirtyVersion;
    let count = 0;
    for (const handle of fields.values()) {
      if (handle.isDirty()) count += 1;
    }
    return count;
  });

  setContext(CONTROL_SIZE_CONTEXT, "md");
  setFormEditContext({
    getMode: () => editMode ?? "field",
    getEditing: () => active,
    getSaving: () => saving,
    register: (handle) => {
      fields.set(handle.id, handle);
      return () => {
        fields.delete(handle.id);
      };
    },
    notifyDraftChange: () => {
      untrack(() => {
        dirtyVersion += 1;
      });
    },
  });

  $effect(() => () => {
    if (savedTimer !== undefined && typeof window !== "undefined") window.clearTimeout(savedTimer);
  });

  function setEditingState(next: boolean): void {
    formError = "";
    editing = next;
    localEditing = next;
    oneditingchange?.(next);
  }

  function cancelBatch(): void {
    if (saving) return;
    for (const handle of fields.values()) handle.reset();
    dirtyVersion += 1;
    setEditingState(false);
  }

  async function saveBatch(): Promise<void> {
    saving = true;
    onsavingchange?.(true);
    try {
      await onconfirm?.();
      for (const handle of fields.values()) handle.commit();
      dirtyVersion += 1;
      setEditingState(false);
      if (typeof window !== "undefined") {
        justSaved = true;
        if (savedTimer !== undefined) window.clearTimeout(savedTimer);
        savedTimer = window.setTimeout(() => {
          justSaved = false;
        }, 2000);
      }
    } catch {
      formError = saveErrorMessage;
    } finally {
      saving = false;
      onsavingchange?.(false);
    }
  }

  function handleSubmit(event: SubmitEvent & { currentTarget: EventTarget & HTMLFormElement }): void {
    if (editMode === "form") {
      event.preventDefault();
      if (active) {
        if (saving) return;
        formError = "";
        const skipNative = rest.novalidate || event.submitter?.hasAttribute("formnovalidate");
        if (!validateEditBatch(fields.values(), skipNative ? undefined : event.currentTarget)) return;
        void saveBatch();
      }
      onsubmit?.(event);
      return;
    }
    onsubmit?.(event);
  }

  function handleKeydown(event: KeyboardEvent & { currentTarget: EventTarget & HTMLFormElement }): void {
    onkeydown?.(event);
    if (
      editMode === "form" &&
      active &&
      event.key === "Escape" &&
      !event.defaultPrevented &&
      !event.isComposing &&
      !saving
    ) {
      event.preventDefault();
      cancelBatch();
    }
  }
</script>

<!-- svelte-ignore a11y_no_noninteractive_element_interactions -->
<form
  {...rest}
  bind:this={ref}
  novalidate={editMode === "form" && active ? true : rest.novalidate}
  data-edit-mode={editMode}
  data-editing={editMode === "form" ? (active ? "true" : "false") : undefined}
  aria-busy={editMode === "form" && saving ? "true" : rest["aria-busy"]}
  onsubmit={handleSubmit}
  onkeydown={handleKeydown}
  class={form({ dividers: measure === "full" && dividers, editBar: editMode === "form" && showActions, class: className })}
>
  {#if measure !== "full"}
    <div data-form-fields class={fieldsClass}>
      {@render children?.()}
    </div>
  {:else}
    {@render children?.()}
  {/if}
  {#if editMode === "form" && !showActions && formError}
    <p role="alert" class={barStyles.error()}>{formError}</p>
  {/if}
  {#if editMode === "form" && showActions}
    <div data-form-edit-bar class={barStyles.bar()}>
      <div>
        {#if formError}
          <p role="alert" class={barStyles.error()}>{formError}</p>
        {:else if active}
          <span class={barStyles.status()}>{formatEditStatus(dirtyCount)}</span>
        {:else if justSaved}
          <span data-form-saved role="status" class={barStyles.saved()}>✓ {savedLabel}</span>
        {/if}
      </div>
      <div class={barStyles.actions()}>
        {#if active}
          <Button variant="ghost" disabled={saving} onclick={cancelBatch}>{cancelLabel}</Button>
          <Button type="submit" variant="primary" disabled={saving} loading={saving}>{saveLabel}</Button>
        {:else}
          <Button
            type="button"
            variant="secondary"
            icon="pencil"
            data-form-edit-trigger
            onclick={() => setEditingState(true)}
          >
            {editLabel}
          </Button>
        {/if}
      </div>
    </div>
  {/if}
</form>
