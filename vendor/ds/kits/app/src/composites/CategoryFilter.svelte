<!-- Multiple announced category filters, composed from canonical Base form contracts. -->
<script lang="ts">
  import type { CategoryFilterContract } from "../core/contracts/categoryfilter";
  import { untrack } from "svelte";
  import { Checkbox, Fieldset, Icon, afterFormReset, associatedForm, quietControl } from "@reddb-io/design-system/base";
  import type { HTMLFieldsetAttributes } from "svelte/elements";
  import { categoryValues } from "../core/category-filter";
  import { categoryFilter, type CategoryFilterOption } from "./category-filter.variants";

  interface Props extends CategoryFilterContract, Omit<HTMLFieldsetAttributes, keyof CategoryFilterContract | "children" | "class" | "name"> {
    /** Extra classes, merged over the root slot's own, onto the fieldset. */
    class?: string;
    /** Called with the active category values after each change. */
    onvaluechange?: (value: string[]) => void;
  }

  let {
    legend,
    grouped = false,
    collapsible = false,
    defaultCollapsed = false,
    options,
    value = $bindable(),
    name,
    disabled = false,
    class: className,
    listClass,
    optionClass,
    onvaluechange,
    ...rest
  }: Props = $props();
  const styles = $derived(categoryFilter({ collapsible, grouped }));
  const listId = $props.id();
  let collapsed = $state(untrack(() => defaultCollapsed));

  const active = $derived(value ?? []);
  const selected = $derived(options.filter(option => active.includes(option.value)).length);
  let element = $state<HTMLFieldSetElement>();
  const initial = untrack(() => [...active]);
  $effect(() => afterFormReset(associatedForm(element, rest.form), () => {
    value = [...initial];
  }));

  function change(option: string, checked: boolean): void {
    const next = categoryValues(active, option, checked);
    value = next;
    onvaluechange?.([...next]);
  }
</script>

<Fieldset
  bind:ref={element}
  {...rest}
  {legend}
  legendClass={collapsible ? "sr-only" : undefined}
  {disabled}
  data-category-filter
  class={styles.root({ class: className })}
>
  {#if collapsible}
    <button type="button" class={quietControl({ ink: "foreground", focus: "inset", class: styles.trigger() })}
      aria-expanded={!collapsed} aria-controls={listId} onclick={() => collapsed = !collapsed}>
      {legend}
      {#if selected > 0}<span class={styles.count()}>{selected}/{options.length}</span>{/if}
      <span aria-hidden="true" class={styles.indicator()}><Icon icon="chevron-down" size="sm" /></span>
    </button>
  {/if}
  <div id={listId} data-category-filter-list hidden={collapsible && collapsed} class={styles.list({ class: listClass })}>
    {#each options as option, index (option.value)}
      {@const countId = option.count === undefined ? undefined : `${listId}-count-${index}`}
      <div class={styles.row()}>
        <Checkbox
          label={option.label}
          {name}
          value={option.value}
          checked={active.includes(option.value)}
          disabled={disabled || option.disabled}
          aria-describedby={countId}
          fieldClass={styles.option({ class: optionClass })}
          oncheckedchange={(checked) => change(option.value, checked)}
        />
        {#if countId}<span id={countId} class={styles.count()}>{grouped ? option.count : `(${option.count})`}</span>{/if}
      </div>
    {/each}
  </div>
</Fieldset>
