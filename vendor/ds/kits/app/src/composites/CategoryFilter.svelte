<!-- Multiple announced category filters, composed from canonical Base form contracts. -->
<script lang="ts">
  import type { CategoryFilterContract } from "../core/contracts/categoryfilter";
  import { untrack } from "svelte";
  import { Checkbox, Fieldset, afterFormReset, associatedForm } from "@reddb-io/design-system/base";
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
  const styles = categoryFilter();

  const active = $derived(value ?? []);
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
  {disabled}
  data-category-filter
  class={styles.root({ class: className })}
>
  <div data-category-filter-list class={styles.list({ class: listClass })}>
    {#each options as option (option.value)}
      <Checkbox
        label={option.label}
        {name}
        value={option.value}
        checked={active.includes(option.value)}
        disabled={disabled || option.disabled}
        fieldClass={styles.option({ class: optionClass })}
        oncheckedchange={(checked) => change(option.value, checked)}
      />
    {/each}
  </div>
</Fieldset>
