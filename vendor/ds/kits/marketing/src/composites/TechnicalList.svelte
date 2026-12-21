<!-- Structured technical claims with optional metadata, command, and explanation. -->
<script module lang="ts">
export * from "../core/models/technicallist";
</script>

<script lang="ts">
import type {TechnicalListItem} from "../core/models/technicallist";
 import type {TechnicalListContract} from "../core/contracts/technicallist";
  import { Stack } from "@reddb-io/design-system/base";
  import type { HTMLOlAttributes } from "svelte/elements";

  interface Props extends Omit<Omit<HTMLOlAttributes, "children" | "class">, keyof TechnicalListContract>, TechnicalListContract {
    /** Extra classes merged onto the root ordered list. */
    class?: string;
  }

  const {
    items,
    label,
    ink,
    class: className,
    ...rest
  }: Props = $props();

  const resolvedInk = $derived(ink ?? "default");
  const borderClass = $derived(resolvedInk === "inverted" ? "border-current/30" : "border-muted");
  const secondaryClass = $derived(resolvedInk === "inverted" ? "text-current/75" : "text-ink-muted");
</script>

<!-- The list is its own size container: title, metadata and detail
     share a row from the `xl` container step (36rem) and stack below it.
     Metadata is the Theme's eyebrow role, detail the caption role. -->
<ol
  {...(rest as Record<string, unknown>)}
  data-technical-list
  data-technical-list-ink={resolvedInk}
  aria-label={label}
  class={`@container/technical-list w-full m-0 list-none border-t p-0 ${borderClass} ${className ?? ""}`}
>
  {#each items as item (item.id)}
    <li
      data-technical-list-item
      data-technical-list-id={item.id}
      class={`grid gap-[var(--reddb-spatial-gap-sm)] border-b py-[var(--reddb-spatial-inset-md)] @xl/technical-list:grid-cols-[8rem_8rem_minmax(0,1fr)] @xl/technical-list:items-baseline @xl/technical-list:gap-[var(--reddb-spatial-gap-md)] ${borderClass}`}
    >
      <strong>{item.title}</strong>
      <span class={`text-eyebrow uppercase ${secondaryClass}`}>{item.meta ?? ""}</span>
      <Stack gap="sm" class="min-w-0">
        {#if item.code}
          <code class={`wrap-anywhere text-caption ${secondaryClass}`}>{item.code}</code>
        {/if}
        {#if item.description}
          <p class={`m-0 text-caption ${secondaryClass}`}>{item.description}</p>
        {/if}
      </Stack>
    </li>
  {/each}
</ol>
