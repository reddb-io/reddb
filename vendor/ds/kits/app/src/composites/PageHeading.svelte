<!-- The one title at the root of an application page's document outline. -->
<script lang="ts">
  import type { PageHeadingContract } from "../core/contracts/pageheading";
  import { setContext, type Snippet } from "svelte";
  import type { HTMLAttributes } from "svelte/elements";
  import { CONTROL_SIZE_CONTEXT, Heading, Stack } from "@reddb-io/design-system/base";
  import { pageHeading } from "./page-heading.variants";

  interface Props extends PageHeadingContract, Omit<HTMLAttributes<HTMLDivElement>, keyof PageHeadingContract | "class" | "title"> {
    /** Caller-owned context such as canonical Breadcrumbs. */
    context?: Snippet;
    /** Caller-owned canonical links and controls, kept in document order. */
    actions?: Snippet;
    /**
     * Extra classes, merged over the root slot's own, onto the wrapper around the title and
     * actions.
     */
    class?: string;
  }

  const {
    title,
    description,
    context,
    actions,
    class: className,
    ...rest
  }: Props = $props();

  setContext(CONTROL_SIZE_CONTEXT, "md");
  const slots = $derived(pageHeading());
</script>

<div
  {...(rest as Record<string, unknown>)}
  data-page-heading
  class={slots.root({ class: className })}
>
  <Stack gap="sm" class={slots.identity()}>
    {#if context}<div data-page-heading-context class={slots.context()}>{@render context()}</div>{/if}
    <Heading level={1} role="title" class={slots.title()}>{title}</Heading>
    {#if description}<p class={slots.description()}>{description}</p>{/if}
  </Stack>
  {#if actions}
    <div data-page-heading-actions class={slots.actions()}>{@render actions()}</div>
  {/if}
</div>
