<!-- One expandable region, composed from Bits UI Collapsible and the canonical Button. -->
<script lang="ts">
  import type { DisclosureContract } from "./core/contracts/disclosure";
  import type { Snippet } from "svelte";
  import { Collapsible as Bits } from "bits-ui";
  import Button from "./Button.svelte";
  import Icon from "./Icon.svelte";
  import { sanitizeCollapsibleStyle } from "./collapsible.style";
  import { disclosure } from "./disclosure.variants";
  import { UnfoldTracker } from "./core/unfold";
  import { getQuietDefaults } from "./quiet-defaults";
  import { isQuiet, disclosureDefaultVariant } from "./core/quiet-defaults";

  interface Props extends DisclosureContract {
    /** Called with the next open state. */
    onopenchange?: (open: boolean) => void;
    /** Content of the expandable region, rendered only while it is open. */
    children?: Snippet;
    /** Extra classes merged onto the disclosure root. */
    class?: string;
  }

  let {
    label,
    open = $bindable(false),
    disabled = false,
    variant: ownVariant,
    onopenchange,
    children,
    class: className,
    triggerClass,
    contentClass,
  }: Props = $props();
  const quietRegion = getQuietDefaults();
  const variant = $derived(ownVariant ?? disclosureDefaultVariant(isQuiet(quietRegion)));

  const uid = $props.id();
  const triggerId = `${uid}-trigger`;
  const styles = $derived(disclosure({ variant }));
  // A panel opened after it was seen closed unfolds; one open on first render appears as it is.
  const unfolds = new UnfoldTracker();
  const unfold = $derived(unfolds.update(["panel"], open ? ["panel"] : []).size > 0);
  // Read on every change, not only while the panel is drawn, so a closed state is seen.
  $effect.pre(() => void unfold);

  function update(next: boolean): void {
    open = next;
    onopenchange?.(next);
  }
</script>

<Bits.Root
  {open}
  onOpenChange={update}
  {disabled}
  data-disclosure
  data-variant={variant}
  class={styles.root({ class: className })}
>
  <Bits.Trigger>
    {#snippet child({ props })}
      <Button
        {...props}
        id={triggerId}
        variant={variant === "flush" ? "text" : "secondary"}
        size="sm"
        class={styles.trigger({ class: triggerClass })}
      >
        {label}
        <span aria-hidden="true" class={styles.indicator()}><Icon icon="chevron-down" size="text" aria-hidden="true" /></span>
      </Button>
    {/snippet}
  </Bits.Trigger>
  <Bits.Content forceMount={true}>
    {#snippet child({ props, open: contentOpen })}
      {#if contentOpen}
        <div
          {...props}
          style={sanitizeCollapsibleStyle(props.style)}
          role="region"
          aria-labelledby={triggerId}
          data-unfold={unfold || undefined}
          class={styles.content({ class: contentClass })}
        >
          {@render children?.()}
        </div>
      {/if}
    {/snippet}
  </Bits.Content>
</Bits.Root>
