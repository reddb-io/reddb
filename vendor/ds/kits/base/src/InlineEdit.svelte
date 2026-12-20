<script lang="ts">
  import { tick, untrack } from "svelte";
  import { watchInlineEditExit } from "./core/focus-scope";
  import Button from "./Button.svelte";
  import Input from "./Input.svelte";
  import Textarea from "./Textarea.svelte";
  import Select from "./Select.svelte";
  import Icon, { type IconGlyph } from "./Icon.svelte";
  import { quietControl } from "./quiet-control.variants";
  import { inlineEdit } from "./inline-edit.variants";
  import { getFormEditContext } from "./form-edit-context";
  import { createInlineEditSession, inlineEditDraftError, inlineEditEmpty, inlineEditReadValue, type InlineEditContract } from "./core/inline-edit";

  interface Props extends InlineEditContract {
    /** Optional decorative glyph, rendered through Icon in both the read view and editor. */
    icon?: IconGlyph;
    /** Reports a committed value after validation and persistence succeed. */
    onvaluechange?: (value: string) => void;
    /** Reports entry into or exit from editing. */
    oneditingchange?: (editing: boolean) => void;
    /** Optional persistence operation. A rejection keeps the draft open. */
    onconfirm?: (value: string) => void | Promise<void>;
    /** Extra classes on the field group. */
    class?: string;
  }
  let {
    label,
    description,
    icon,
    presentation = "text",
    layout = "stacked",
    control = "input",
    options,
    searchPlaceholder,
    emptyText,
    suffix,
    rows = 3,
    activateOnClick,
    saveOnBlur = false,
    editVisibility,
    sourceLabel,
    savedLabel = "Saved",
    inputType = "text",
    value = $bindable(),
    onvaluechange,
    editing = $bindable(),
    defaultEditing = false,
    oneditingchange,
    validate,
    onconfirm,
    disabled = false,
    required = true,
    maxlength,
    emptyLabel: suppliedEmptyLabel,
    editLabel = "Edit",
    saveLabel = "Save",
    cancelLabel = "Cancel",
    actionStyle = "text",
    clearable = false,
    clearLabel = "Clear",
    requiredMessage = "Enter a value.",
    unavailableMessage,
    saveErrorMessage = "Could not save. Try again.",
    class: className,
  }: Props = $props();

  const id = $props.id();
  const emptyLabel = $derived(suppliedEmptyLabel ?? "Untitled");
  const formCtx = getFormEditContext();
  const formControlled = $derived(formCtx?.getMode() === "form" && !disabled);
  const isEmpty = $derived(inlineEditEmpty(value));
  // Local edits must not submit or validate the surrounding Form.
  const localEditor = $derived(Boolean(formCtx) && !formControlled);
  const resolvedVisibility = $derived(editVisibility ?? (presentation === "field" && !isEmpty ? "hover" : "always"));
  const clickToEdit = $derived(activateOnClick ?? presentation === "field");
  const styles = $derived(
    inlineEdit({
      editVisibility: resolvedVisibility,
      presentation,
      layout,
      empty: isEmpty,
      withIcon: Boolean(icon),
      withSuffix: Boolean(suffix) && control === "input",
    }),
  );

  let localEditing = $state(untrack(() => defaultEditing));
  const active = $derived(formControlled ? Boolean(formCtx?.getEditing()) : (editing ?? localEditing));
  const initial = untrack(() => value);
  let draftState = $state({ draft: initial, error: "", saving: false });
  const isSaving = $derived(draftState.saving || Boolean(formControlled && formCtx?.getSaving()));
  let justSaved = $state(false);
  let savedTimer: number | undefined;
  const session = createInlineEditSession(initial, (next) => {
    draftState = next;
  });

  let input = $state<HTMLInputElement>();
  let textareaEl = $state<HTMLTextAreaElement>();
  let selectEl = $state<HTMLSelectElement>();
  let formEl = $state<HTMLElement>();
  let readRow = $state<HTMLDivElement>();
  let previous = { active: false, value: initial };
  let restoreFocus = false;

  function focusEditor(): void {
    if (control === "textarea") {
      textareaEl?.focus();
      textareaEl?.select();
    } else if (control === "select") {
      selectEl?.focus();
    } else {
      input?.focus();
      input?.select();
    }
  }

  $effect(() => {
    const next = { active, value };
    const was = previous;
    if (next.value !== was.value || next.active !== was.active) session.reset(next.value);
    if (!formControlled && next.active && (!was.active || next.value !== was.value)) {
      void tick().then(() => focusEditor());
    }
    if (!formControlled && !next.active && restoreFocus) {
      restoreFocus = false;
      void tick().then(() => readRow?.querySelector<HTMLButtonElement>("button")?.focus());
    }
    previous = next;
  });

  $effect(() => {
    if (!formCtx || !formControlled) return;
    return formCtx.register({
      id,
      isDirty: () => draftState.draft !== value,
      validate: () => {
        const err = inlineEditDraftError(draftState.draft, {
          control, options, unavailableMessage, required, requiredMessage, validate,
        });
        draftState = { ...draftState, error: err };
        return err;
      },
      focus: () => {
        void tick().then(() => focusEditor());
      },
      commit: () => {
        const nextVal = draftState.draft;
        if (nextVal !== value) {
          value = nextVal;
          onvaluechange?.(nextVal);
        }
        session.reset(nextVal);
      },
      reset: () => {
        session.reset(value);
      },
    });
  });

  function updateDraft(next: string): void {
    session.change(next);
    if (formControlled) formCtx?.notifyDraftChange();
  }
  $effect(() => () => {
    session.invalidate();
    if (savedTimer !== undefined && typeof window !== "undefined") window.clearTimeout(savedTimer);
  });

  function setEditing(next: boolean, restore = true): void {
    if (next && disabled) return;
    if (!next) restoreFocus = restore;
    editing = next;
    localEditing = next;
    oneditingchange?.(next);
  }

  function flashSaved(): void {
    if (presentation !== "field" || typeof window === "undefined") return;
    justSaved = true;
    if (savedTimer !== undefined) window.clearTimeout(savedTimer);
    savedTimer = window.setTimeout(() => {
      justSaved = false;
    }, 1800);
  }

  async function commit(restore = true): Promise<void> {
    if (disabled) return;
    const result = await session.save({ control, options, unavailableMessage, required, requiredMessage, saveErrorMessage, validate, confirm: onconfirm });
    if (result.status === "committed") {
      value = result.value;
      onvaluechange?.(result.value);
      setEditing(false, restore);
      flashSaved();
    } else if (restore && (result.status === "invalid" || result.status === "failed")) {
      await tick();
      focusEditor();
    }
  }

  async function save(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    await commit();
  }

  function cancel(): void {
    if (!session.state.saving) {
      session.reset(value);
      setEditing(false);
    }
  }

  async function clearValue(): Promise<void> {
    if (disabled || !clearable) return;
    const result = await session.clear({ saveErrorMessage, confirm: onconfirm });
    if (result.status === "committed") {
      value = "";
      onvaluechange?.("");
      setEditing(false);
      flashSaved();
    } else if (result.status === "failed") {
      await tick();
      focusEditor();
    }
  }

  $effect(() => {
    if (active && !formControlled && saveOnBlur && formEl) {
      return watchInlineEditExit(formEl, () => {
        if (disabled || session.state.saving) return;
        if (session.state.draft === value) setEditing(false, false);
        else void commit(false);
      });
    }
  });

  const displayText = $derived(inlineEditReadValue(value, inputType, emptyLabel, control === "select" ? options ?? [] : undefined, unavailableMessage));
  const editorSize = $derived(!formControlled && presentation === "text" ? "sm" : "md");
  const needsColumnWrapper = $derived(layout === "row" || Boolean(description));
</script>

{#snippet editorControl()}
  <div class={styles.field()}>
    {#if icon && control === "input"}
      <span aria-hidden="true" class={styles.inputIcon()}><Icon {icon} size="sm" color="current" focusable="false" /></span>
    {/if}
    {#if control === "textarea"}
      <Textarea
        bind:ref={textareaEl}
        {rows}
        value={draftState.draft}
        placeholder={presentation === "field" ? emptyLabel : undefined}
        onvaluechange={(next) => updateDraft(String(next ?? ""))}
        aria-labelledby={`${id}-label`}
        form={localEditor ? "" : undefined}
        aria-invalid={draftState.error ? "true" : undefined}
        aria-describedby={draftState.error ? `${id}-error` : undefined}
        {maxlength}
        {required}
        disabled={disabled || isSaving}
        class={styles.input()}
        onkeydown={(event) => {
          if (formControlled) return;
          if (event.key === "Escape" && !event.isComposing && !session.state.saving) {
            event.preventDefault();
            event.stopPropagation();
            cancel();
          } else if (event.key === "Enter" && (event.metaKey || event.ctrlKey) && !event.isComposing) {
            event.preventDefault();
            void commit();
          }
        }}
      />
    {:else if control === "select"}
      <Select
        bind:ref={selectEl}
        options={options ?? []}
        placeholder={suppliedEmptyLabel}
        {searchPlaceholder}
        {emptyText}
        size={editorSize}
        value={draftState.draft}
        onvaluechange={(next) => updateDraft(String(next ?? ""))}
        aria-labelledby={`${id}-label`}
        form={localEditor ? "" : undefined}
        aria-invalid={draftState.error ? "true" : undefined}
        aria-describedby={draftState.error ? `${id}-error` : undefined}
        {required}
        disabled={disabled || isSaving}
        class={styles.input()}
        onkeydown={(event) => {
          if (formControlled) return;
          if (event.key === "Escape" && !session.state.saving) {
            event.preventDefault();
            event.stopPropagation();
            cancel();
          }
        }}
      />
    {:else}
      <Input
        bind:ref={input}
        type={inputType}
        size={editorSize}
        value={draftState.draft}
        placeholder={presentation === "field" ? emptyLabel : undefined}
        onvaluechange={(next) => updateDraft(String(next ?? ""))}
        aria-labelledby={`${id}-label`}
        form={localEditor ? "" : undefined}
        aria-invalid={draftState.error ? "true" : undefined}
        aria-describedby={draftState.error ? `${id}-error` : undefined}
        {maxlength}
        {required}
        disabled={disabled || isSaving}
        class={styles.input()}
        onkeydown={(event) => {
          if (formControlled) return;
          if (event.key === "Escape" && !event.isComposing && !session.state.saving) {
            event.preventDefault();
            event.stopPropagation();
            cancel();
          }
          if (event.key === "Enter" && (localEditor || event.isComposing)) {
              event.preventDefault();
              if (!event.isComposing) void commit();
            }
        }}
      />
      {#if suffix}
        <span aria-hidden="true" class={styles.inputSuffix()}>{suffix}</span>
      {/if}
    {/if}
  </div>
{/snippet}

{#snippet editorBlock()}
  {#if formControlled}
    <div class={control === "textarea" ? styles.rowMultiline() : styles.row()}>
      {@render editorControl()}
    </div>
  {:else}
    <!-- svelte-ignore a11y_no_noninteractive_element_interactions -->
    <svelte:element
      this={localEditor ? "div" : "form"}
      role={localEditor ? "group" : undefined}
      bind:this={formEl}
      class={control === "textarea" ? styles.rowMultiline() : styles.row()}
      aria-labelledby={`${id}-label`}
      aria-busy={draftState.saving}
      onsubmit={localEditor ? undefined : save}
      onkeydown={(event: KeyboardEvent) => {
        if (event.key === "Escape" && !event.defaultPrevented && !event.isComposing && !session.state.saving) {
          event.preventDefault();
          event.stopPropagation();
          cancel();
        }
      }}
      novalidate={localEditor ? undefined : true}
    >
      {@render editorControl()}
      {#if actionStyle === "icons"}
        <div class={control === "textarea" ? styles.multilineActions() : styles.iconActions()}>
          <Button
            type={localEditor ? "button" : "submit"} onclick={localEditor ? () => void commit() : undefined}
            size="sm"
            data-inline-edit-save
            aria-label={saveLabel}
            title={saveLabel}
            class={styles.iconActionBtn()}
            disabled={disabled || draftState.saving}
            loading={draftState.saving}
          >
            <Icon icon="check" size="sm" color="current" aria-hidden="true" focusable="false" class={styles.actionIcon()} />
          </Button>
          <Button
            variant="ghost"
            size="sm"
            data-inline-edit-cancel
            aria-label={cancelLabel}
            title={cancelLabel}
            class={styles.iconActionBtn()}
            disabled={draftState.saving}
            onclick={cancel}
          >
            <Icon icon="x" size="sm" color="current" aria-hidden="true" focusable="false" class={styles.actionIcon()} />
          </Button>
          {#if clearable}
            <Button
              variant="ghost"
              size="sm"
              data-inline-edit-clear
              aria-label={clearLabel}
              title={clearLabel}
              class={styles.iconActionClear()}
              disabled={disabled || draftState.saving || (!value && !draftState.draft)}
              onclick={clearValue}
            >
              <Icon icon="trash" size="sm" color="current" aria-hidden="true" focusable="false" class={styles.actionIcon()} />
            </Button>
          {/if}
        </div>
      {:else if control === "textarea"}
        <div class={styles.multilineActions()}>
          {#if clearable}
            <Button variant="ghost" size={editorSize} data-inline-edit-clear disabled={disabled || draftState.saving || (!value && !draftState.draft)} onclick={clearValue}>{clearLabel}</Button>
          {/if}
          <Button variant="ghost" size={editorSize} disabled={draftState.saving} onclick={cancel}>{cancelLabel}</Button>
          <Button type={localEditor ? "button" : "submit"} onclick={localEditor ? () => void commit() : undefined} size={editorSize} disabled={disabled || draftState.saving} loading={draftState.saving}>{saveLabel}</Button>
        </div>
      {:else}
        <Button type={localEditor ? "button" : "submit"} onclick={localEditor ? () => void commit() : undefined} size={editorSize} disabled={disabled || draftState.saving} loading={draftState.saving}>{saveLabel}</Button>
        <Button variant="ghost" size={editorSize} disabled={draftState.saving} onclick={cancel}>{cancelLabel}</Button>
        {#if clearable}
          <Button variant="ghost" size={editorSize} data-inline-edit-clear disabled={disabled || draftState.saving || (!value && !draftState.draft)} onclick={clearValue}>{clearLabel}</Button>
        {/if}
      {/if}
    </svelte:element>
  {/if}
  {#if draftState.error}<p id={`${id}-error`} role="alert" class={styles.error()}>{draftState.error}</p>{/if}
{/snippet}

{#snippet readBlock()}
  {#if formControlled}
    <div bind:this={readRow} class={styles.row()}>
      <div data-inline-edit-static class={styles.fieldStatic()}>
        <span data-inline-edit-value class={styles.fieldValue()}>
          {#if icon}<span aria-hidden="true" class={styles.icon()}><Icon {icon} size="sm" color="current" focusable="false" /></span>{/if}
          <span class={styles.readText()}>{displayText}</span>
          {#if suffix && !isEmpty}<span class={styles.suffix()}>{suffix}</span>{/if}
        </span>
      </div>
    </div>
  {:else if presentation === "field"}
    <div bind:this={readRow} class={styles.row()}>
      <button
        type="button"
        data-inline-edit-trigger
        aria-describedby={id + "-value"}
        {disabled}
        aria-label={`${editLabel} ${label}`}
        class={quietControl({ ink: "foreground", class: styles.fieldTrigger() })}
        onclick={() => setEditing(true)}
      >
        <span id={id + "-value"} data-inline-edit-value class={styles.fieldValue()}>
          {#if icon}<span aria-hidden="true" class={styles.icon()}><Icon {icon} size="sm" color="current" focusable="false" /></span>{/if}
          <span class={styles.readText()}>{displayText}</span>
          {#if suffix && !isEmpty}<span class={styles.suffix()}>{suffix}</span>{/if}
        </span>
        <span class={styles.fieldTrailing()}>
          {#if justSaved}
            <span data-inline-edit-saved role="status" class={styles.savedBadge()}>✓ {savedLabel}</span>
          {/if}
          {#if !disabled}
            <Icon icon="pencil" size="sm" color="current" aria-hidden="true" focusable="false" data-inline-edit-pencil="" class={styles.pencil()} />
          {/if}
        </span>
      </button>
    </div>
  {:else}
    <div bind:this={readRow} class={styles.row()}>
      <!-- svelte-ignore a11y_click_events_have_key_events -->
      <!-- svelte-ignore a11y_no_static_element_interactions -->
      <span
        data-inline-edit-value
        class={styles.value()}
        onclick={clickToEdit && !disabled ? () => setEditing(true) : undefined}
      >
        {#if icon}<span aria-hidden="true" class={styles.icon()}><Icon {icon} size="sm" color="current" focusable="false" /></span>{/if}
        <span class={styles.readText()}>{displayText}</span>
        {#if suffix && !isEmpty}<span class={styles.suffix()}>{suffix}</span>{/if}
      </span>
      <Button size={editorSize} variant="ghost" class={styles.edit()} {disabled} aria-label={`${editLabel} ${label}`} onclick={() => setEditing(true)}>{editLabel}</Button>
    </div>
    {#if presentation === "input"}<p id={`${id}-status`} data-saved-value role="status" class={styles.status()}>{savedLabel}{sourceLabel ? ` · ${sourceLabel}` : ""}</p>{/if}
  {/if}
{/snippet}

{#snippet columns()}
  <div class={styles.meta()}>
    <span id={`${id}-label`} class={styles.label()}>{label}</span>
    {#if description}<p class={styles.description()}>{description}</p>{/if}
  </div>
  <div class={styles.controlColumn()}>
    {#if active}{@render editorBlock()}{:else}{@render readBlock()}{/if}
  </div>
{/snippet}

<div
  role="group"
  aria-labelledby={`${id}-label`}
  aria-describedby={presentation === "input" && !active ? `${id}-status` : undefined}
  class={styles.root({ class: className })}
  data-inline-edit
  data-presentation={presentation}
  data-layout={layout === "row" ? "row" : undefined}
  data-empty={isEmpty ? "true" : undefined}
  data-state={active ? (draftState.saving ? "saving" : "editing") : "saved"}
>
  {#if layout === "row"}
    <div data-inline-edit-columns class={styles.columns()}>{@render columns()}</div>
  {:else if needsColumnWrapper}
    {@render columns()}
  {:else}
    <span id={`${id}-label`} class={styles.label()}>{label}</span>
    {#if active}{@render editorBlock()}{:else}{@render readBlock()}{/if}
  {/if}
</div>
