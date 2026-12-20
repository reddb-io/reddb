<!--
  KeyValueTable — a Primitive: it imports no other Kit component.

  Named values in two aligned columns: request headers, query parameters,
  environment variables. Read-only, a row is its name and value, truncated to
  one line with the whole name or value in its tooltip, its key muted
  (`mutedKeys`), and dense (`xs`) by default. Editable, each becomes Input's quiet `filled` field,
  with a remove button per row and an add row after them; `toggleable` puts an
  enable mark first, and a disabled row is muted but stays editable. `disabled`
  turns the whole table off: every mark, field and button.
-->
<script lang="ts">
  import type { HTMLAttributes } from "svelte/elements";
  import { Icon, quietControl } from "@reddb-io/design-system/base";
  import type { KeyValueTableContract, KeyValueTableRow } from "./core/contracts/keyvaluetable";
  import { appendKeyValueRow, keyValueRowName, patchKeyValueRow, removeKeyValueRow } from "./key-value-table";
  import { keyValueField, keyValueTable } from "./key-value-table.variants";

  interface Props extends KeyValueTableContract, Omit<HTMLAttributes<HTMLDivElement>, keyof KeyValueTableContract | "class" | "children"> {
    /** Called with the next rows after every edit, toggle, removal or addition. */
    onrowschange?: (rows: KeyValueTableRow[]) => void;
    /** Extra classes, merged over the root slot's own. */
    class?: string;
  }

  let {
    label,
    rows = $bindable(),
    editable = false,
    toggleable = false,
    disabled = false,
    nameLabel = "Name",
    valueLabel = "Value",
    addLabel = "Add row",
    emptyLabel = "No entries",
    headerHidden,
    mono = false,
    monoKeys = false,
    mutedKeys = true,
    size,
    onrowschange,
    class: className,
    // A caller's children have no place in the table; keep them off the root element.
    children: _children,
    ...rest
  }: Props & { children?: unknown } = $props();

  const resolvedSize = $derived(size ?? (editable ? "sm" : "xs"));
  // Read-only, the heading row is for assistive technology only; editable, it labels the fields.
  const hidden = $derived(headerHidden ?? !editable);
  const slots = $derived(keyValueTable({ size: resolvedSize, mono, monoKeys, mutedKeys }));

  function commit(next: KeyValueTableRow[]): void {
    if (disabled) return;
    rows = next;
    onrowschange?.(next);
  }
</script>

<div {...rest} role="table" aria-label={label} class={slots.root({ class: className })} data-size={resolvedSize} data-editable={editable || undefined} data-disabled={disabled || undefined}>
  <div role="row" class={slots.header({ class: hidden ? "sr-only" : undefined })} data-header-hidden={hidden || undefined} data-disabled={disabled || undefined}>
    {#if toggleable}<span role="columnheader" class={slots.toggle()}><span class="sr-only">Enabled</span></span>{/if}
    <span role="columnheader" class={slots.name({ monoKeys: false })}>{nameLabel}</span>
    <span role="columnheader" class={slots.value({ mono: false })}>{valueLabel}</span>
    {#if editable}<span role="columnheader" class={slots.action()}><span class="sr-only">Actions</span></span>{/if}
  </div>
  {#each rows as row, index (row.id)}
    {@const named = keyValueRowName(row, index)}
    <div role="row" class={slots.row()} data-row={row.id} data-enabled={row.enabled === false ? "false" : undefined}>
      {#if toggleable}
        <span role="cell" class={slots.toggle()}>
          <label class={slots.target()}>
            <input
              type="checkbox"
              class={slots.check()}
              aria-label="Enable {named}"
              {disabled}
              checked={row.enabled !== false}
              onchange={(event) => commit(patchKeyValueRow(rows, row.id, { enabled: event.currentTarget.checked }))}
            />
          </label>
        </span>
      {/if}
      <span role="cell" class={slots.name()}>
        {#if editable}
          <input
            class={keyValueField({ size: resolvedSize, mono: monoKeys })}
            aria-label="{nameLabel}, {named}"
            {disabled}
            placeholder={nameLabel}
            title={row.name || undefined}
            value={row.name}
            oninput={(event) => commit(patchKeyValueRow(rows, row.id, { name: event.currentTarget.value }))}
          />
        {:else}
          <span class={slots.nameText()} title={row.name}>{row.name}</span>
        {/if}
      </span>
      <span role="cell" class={slots.value()}>
        {#if editable}
          <input
            class={keyValueField({ size: resolvedSize, mono })}
            aria-label="{valueLabel}, {named}"
            {disabled}
            placeholder={valueLabel}
            title={row.value || undefined}
            value={row.value}
            oninput={(event) => commit(patchKeyValueRow(rows, row.id, { value: event.currentTarget.value }))}
          />
        {:else}
          <span class={slots.text()} title={row.value}>{row.value}</span>
        {/if}
        {#if row.badge}<span class={slots.badge()}>{row.badge}</span>{/if}
      </span>
      {#if editable}
        <span role="cell" class={slots.action()}>
          <button
            type="button"
            class={quietControl({ ink: "inherit", class: slots.remove() })}
            aria-label="Remove {named}"
            {disabled}
            onclick={() => commit(removeKeyValueRow(rows, row.id))}
          >
            <Icon icon="x" size="sm" aria-hidden="true" />
          </button>
        </span>
      {/if}
    </div>
  {:else}
    {#if !editable}
      <div role="row" class={slots.row()}><span role="cell" class={slots.empty()}>{emptyLabel}</span></div>
    {/if}
  {/each}
  {#if editable}
    <div role="row" class={slots.row()}>
      <span role="cell">
        <button type="button" class={quietControl({ class: slots.add() })} {disabled} onclick={() => commit(appendKeyValueRow(rows))}>
          <Icon icon="plus" size="sm" aria-hidden="true" />{addLabel}
        </button>
      </span>
    </div>
  {/if}
</div>
