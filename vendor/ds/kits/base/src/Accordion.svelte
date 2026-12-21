<!-- Bits UI keyboard and expanded-state behavior with canonical Button triggers. -->
<script lang="ts">
  import type { AccordionContract } from "./core/contracts/accordion";
  import type { Snippet } from "svelte";
  import { Accordion as Bits } from "bits-ui";
  import Button from "./Button.svelte";
  import Icon from "./Icon.svelte";
  import { sanitizeCollapsibleStyle } from "./collapsible.style";
  import { accordion, type AccordionItem } from "./accordion.variants";
  import { UnfoldTracker } from "./core/unfold";

  interface Props extends AccordionContract {
    /** Called with the expanded item values after each change. */
    onvaluechange?: (value: readonly string[]) => void;
    /**
     * Panel content for a section, called with `{ value }` of the item it belongs to so the caller
     * picks the content.
     */
    children?: Snippet<[{ value: string }]>;
    /**
     * Extra classes merged onto the accordion root, the element that carries the accessible name.
     */
    class?: string;
  }

  let {
    label,
    items,
    value = $bindable(),
    multiple = false,
    disabled = false,
    headingLevel = 3,
    hiddenUntilFound = false,
    onvaluechange,
    children,
    class: className,
    triggerClass,
    contentClass,
  }: Props = $props();

  const uid = $props.id();
  const styles = accordion();

  const current = $derived(value ?? []);
  // A section opened after it was seen closed unfolds; one open on first render appears as it is.
  const unfolds = new UnfoldTracker();
  const unfolding = $derived(unfolds.update(items.map((item) => item.value), current));
  // Read on every change, not only while a section is drawn, so a closed state is seen.
  $effect.pre(() => void unfolding);

  function update(next: string[]): void {
    const normalized = multiple ? next : next.slice(-1);
    value = normalized;
    onvaluechange?.(normalized);
  }
</script>

<Bits.Root
  type="multiple"
  value={current}
  onValueChange={update}
  {disabled}
  loop={true}
  data-accordion
  aria-label={label}
  class={styles.root({ class: className })}
>
  {#each items as item, index (item.value)}
    {@const triggerId = `${uid}-${index}-trigger`}
    {@const contentId = `${uid}-${index}-content`}
    <Bits.Item value={item.value} disabled={item.disabled} class={styles.item()}>
      <Bits.Header level={headingLevel} class={styles.header()}>
        <Bits.Trigger>
          {#snippet child({ props })}
            <Button
              {...props}
              id={triggerId}
              aria-controls={contentId}
              variant="ghost"
              size="sm"
              class={styles.trigger({ class: triggerClass })}
            >
              <span class={styles.label()} data-accordion-label>{item.label}</span>
              <span aria-hidden="true" class={styles.indicator()}><Icon icon="chevron-down" size="text" aria-hidden="true" /></span>
            </Button>
          {/snippet}
        </Bits.Trigger>
      </Bits.Header>
      <Bits.Content {hiddenUntilFound}>
        {#snippet child({ props })}
          <div
            {...props}
            style={sanitizeCollapsibleStyle(props.style)}
            id={contentId}
            role="region"
            aria-labelledby={triggerId}
            data-unfold={unfolding.has(item.value) || undefined}
            class={styles.content({ class: contentClass })}
          >
            {@render children?.({ value: item.value })}
          </div>
        {/snippet}
      </Bits.Content>
    </Bits.Item>
  {/each}
</Bits.Root>
