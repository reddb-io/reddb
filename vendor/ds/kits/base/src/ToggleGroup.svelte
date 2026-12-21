<!-- Exactly one pressed option, composed from canonical Fieldset and ToggleButton. -->
<script lang="ts">
  import { getContext, untrack, type Snippet } from "svelte";
  import { CONTROL_SIZE_CONTEXT, resolveControlSize, type ControlSize } from "./core/control-size";
  import { afterFormReset, associatedForm } from "./core/native-controls";
  import { blinkOnSelect } from "./core/flourish";
  import { revealToggle, toggleGroupTarget, toggleGroupValue, type ToggleGroupContract } from "./core/toggle-group";
  import type { HTMLFieldsetAttributes } from "svelte/elements";
  import Fieldset from "./Fieldset.svelte";
  import ToggleButton from "./ToggleButton.svelte";
  import { toggleGroup, type ToggleGroupOption } from "./toggle-group.variants";
  import { getQuietDefaults } from "./quiet-defaults";
  import { isQuiet, toggleGroupDefaultVariant } from "./core/quiet-defaults";

  interface Props extends ToggleGroupContract, Omit<HTMLFieldsetAttributes, "children" | "class" | "name" | "disabled"> {
    /** Extra classes merged onto the native fieldset. */
    class?: string;
    /** Non-interactive visual content per segment, e.g. an Icon. The option label stays its accessible name. */
    optionContent?: Snippet<[ToggleGroupOption]>;
    /** Called with a newly selected option; reset does not emit a user change. */
    onvaluechange?: (value: string) => void;
  }

  let {
    legend,
    options,
    value = $bindable(),
    defaultValue,
    name,
    disabled = false,
    help,
    error,
    size: ownSize,
    variant: ownVariant,
    class: className,
    overflow = "scroll",
    listClass,
    optionClass,
    optionContent,
    onvaluechange,
    ...rest
  }: Props = $props();
  const quietRegion = getQuietDefaults();
  const variant = $derived(ownVariant ?? toggleGroupDefaultVariant(isQuiet(quietRegion)));
  const groupSize = getContext<ControlSize | undefined>(CONTROL_SIZE_CONTEXT);
  const resolvedSize = $derived(resolveControlSize(ownSize, groupSize));
  const styles = $derived(toggleGroup({ invalid: Boolean(error), size: resolvedSize, overflow, variant }));
  const initial = untrack(() => value ?? defaultValue);
  let local = $state(initial);
  const selected = $derived(toggleGroupValue(options, value ?? local));
  let element = $state<HTMLFieldSetElement>();
  let list: HTMLDivElement;
  $effect(() => afterFormReset(associatedForm(element, rest.form), () => { local = initial; value = initial; }));
  // The option the user picks blinks once at expressive and playful.
  $effect(() => (list ? blinkOnSelect(list, '[aria-pressed="true"]') : undefined));

  function choose(option: ToggleGroupOption): void {
    if (disabled || element?.matches(":disabled") || option.disabled || option.value === selected) return;
    value = option.value;
    onvaluechange?.(option.value);
  }

  function move(event: KeyboardEvent, current: number): void {
    if (disabled || element?.matches(":disabled")) return;
    const next = toggleGroupTarget(options, current, event.key, getComputedStyle(list).direction === "rtl");
    if (next === undefined) return;
    event.preventDefault();
    choose(options[next]!);
    revealToggle(list, next);
  }
</script>

<Fieldset {...rest} bind:ref={element} {legend} {disabled} {help} {error} class={styles.root({ class: className })} data-toggle-group>
  {#snippet children(control)}
    <div bind:this={list} class={styles.list({ class: listClass })} role="group" aria-label={legend} data-overflow={overflow}>
      {#each options as option, index (option.value)}
        <ToggleButton
          {...control}
          label={option.label}
          pressed={option.value === selected}
          allowUnpress={false}
          disabled={disabled || option.disabled}
          class={styles.option({ class: optionClass })}
          tabindex={option.value === selected ? 0 : -1}
          data-toggle-value={option.value}
          title={optionContent ? option.label : undefined}
          children={optionContent ? segment : undefined}
          onclick={() => choose(option)}
          onkeydown={(event) => move(event, index)}
        />
        {#snippet segment()}{@render optionContent?.(option)}{/snippet}
      {/each}
    </div>
    {#if name && selected !== undefined}
      <input type="hidden" {name} value={selected} {disabled} form={rest.form} />
    {/if}
  {/snippet}
</Fieldset>
