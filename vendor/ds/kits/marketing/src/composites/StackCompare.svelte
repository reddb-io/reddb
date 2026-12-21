<!-- Side-by-side system comparison that collapses without losing either architecture. -->
<script module lang="ts">
export * from "../core/models/stackcompare";
</script>

<script lang="ts">
import type {StackCompareItem} from "../core/models/stackcompare";
 import type {StackCompareContract} from "../core/contracts/stackcompare";
  import { Stack, type HeadingLevel } from "@reddb-io/design-system/base";
  import type { HTMLAttributes } from "svelte/elements";

  interface Props extends Omit<Omit<HTMLAttributes<HTMLDivElement>, "class">, keyof StackCompareContract>, StackCompareContract {
    /**
     * Extra classes merged onto the root group element, which is the comparison's size container.
     */
    class?: string;
  }

  const {
    fragmented,
    unified,
    fragmentedTitle = "Fragmented stack",
    unifiedTitle = "RedDB",
    headingLevel = 3,
    label = `${fragmentedTitle} compared with ${unifiedTitle}`,
    class: className,
    ...rest
  }: Props = $props();
</script>

<!-- The root is the size container and the comparison an inner grid (a box
     cannot query its own width): the two stacks sit side by side from
     the `2xl` container step (42rem) and stack below it, the connector turning
     from down to across. Labels are the Theme's eyebrow role. -->
<div
  {...(rest as Record<string, unknown>)}
  data-stack-compare
  class={`@container/stack-compare w-full min-w-0 ${className ?? ""}`}
  role="group"
  aria-label={label}
>
  <div
    data-stack-compare-layout
    class="grid items-center gap-[var(--reddb-spatial-gap-md)] @2xl/stack-compare:grid-cols-[minmax(0,1fr)_auto_minmax(0,1fr)]"
  >
    <Stack gap="md" class="min-h-full border border-muted bg-muted p-[var(--reddb-spatial-inset-md)]">
      {#if headingLevel === 2}<h2 class="m-0 text-eyebrow uppercase text-ink-muted">{fragmentedTitle}</h2>
      {:else if headingLevel === 3}<h3 class="m-0 text-eyebrow uppercase text-ink-muted">{fragmentedTitle}</h3>
      {:else if headingLevel === 4}<h4 class="m-0 text-eyebrow uppercase text-ink-muted">{fragmentedTitle}</h4>
      {:else if headingLevel === 5}<h5 class="m-0 text-eyebrow uppercase text-ink-muted">{fragmentedTitle}</h5>
      {:else}<h6 class="m-0 text-eyebrow uppercase text-ink-muted">{fragmentedTitle}</h6>{/if}
      <dl class="m-0 divide-y divide-foreground/10">
        {#each fragmented as item (item.name)}
          <div class="flex items-baseline justify-between gap-[var(--reddb-spatial-gap-md)] py-[var(--reddb-spatial-inset-sm)]">
            <dt class="font-medium">{item.name}</dt>
            <dd class="m-0 text-caption text-ink-muted">{item.detail}</dd>
          </div>
        {/each}
      </dl>
    </Stack>

    <span class="mx-auto grid size-[var(--reddb-spatial-control-height-2xl)] place-items-center border border-muted bg-primary text-on-primary" aria-hidden="true">
      <span class="block h-3 w-3 rotate-135 border-e border-t border-current @2xl/stack-compare:rotate-45"></span>
    </span>

    <Stack gap="md" class="min-h-full border border-primary bg-foreground p-[var(--reddb-spatial-inset-md)] text-background">
      {#if headingLevel === 2}<h2 class="m-0 text-eyebrow uppercase text-background/70">{unifiedTitle}</h2>
      {:else if headingLevel === 3}<h3 class="m-0 text-eyebrow uppercase text-background/70">{unifiedTitle}</h3>
      {:else if headingLevel === 4}<h4 class="m-0 text-eyebrow uppercase text-background/70">{unifiedTitle}</h4>
      {:else if headingLevel === 5}<h5 class="m-0 text-eyebrow uppercase text-background/70">{unifiedTitle}</h5>
      {:else}<h6 class="m-0 text-eyebrow uppercase text-background/70">{unifiedTitle}</h6>{/if}
      <dl class="m-0 divide-y divide-background/15">
        {#each unified as item (item.name)}
          <div class="flex items-baseline justify-between gap-[var(--reddb-spatial-gap-md)] py-[var(--reddb-spatial-inset-sm)]">
            <dt class="font-medium">{item.name}</dt>
            <dd class="m-0 text-caption text-background/70">{item.detail}</dd>
          </div>
        {/each}
      </dl>
    </Stack>
  </div>
</div>
