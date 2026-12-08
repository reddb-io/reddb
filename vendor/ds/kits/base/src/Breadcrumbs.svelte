<script module lang="ts">
  export type { BreadcrumbItem } from "./core/breadcrumbs";
</script>

<script lang="ts">
  import { untrack } from "svelte";
  import { breadcrumbMenuItems, collapseBreadcrumbs, type BreadcrumbItem } from "./core/breadcrumbs";
  import { observeRowCollapse, rowEntries, type CollapsibleRowOverflow, type RowCollapseObserver } from "./core/overflow";
  import DropdownMenu from "./DropdownMenu.svelte";
  import Link from "./Link.svelte";
  import { breadcrumbs } from "./breadcrumbs.variants";
  import { breadcrumbList, jsonLdScript } from "./structured-data";

  interface Props {
    /**
     * The trail in order. An item with `current` marks the page you are on; one without `href` is
     * plain text.
     */
    items: readonly BreadcrumbItem[];
    /** Accessible name of the navigation landmark. Defaults to `Breadcrumbs`. */
    label?: string;
    /**
     * Opt in to emitting the trail as a schema.org `BreadcrumbList` JSON-LD block (ADR 0028).
     * `true` keeps each `href` as written; `{ origin }` resolves root-relative hrefs to absolute
     * URLs, which search engines expect. Defaults to `false`, so a page that already emits the
     * trail elsewhere never emits it twice.
     */
    structuredData?: boolean | { origin: string };
    /**
     * What the trail does when it does not fit (ADR 0053): `wrap` adds lines, or `collapse` keeps
     * one line, measures it and moves the middle crumbs into a labelled "More" menu, always keeping
     * the first crumb and the current one. A collapsing trail takes the full width its container
     * gives it. Defaults to `collapse` (ADR 0053).
     */
    overflow?: CollapsibleRowOverflow;
    /** Accessible name and visible text of the "More" menu trigger when crumbs collapse. Defaults to `More`. */
    moreLabel?: string;
    /** Extra classes merged onto the `nav` root. */
    class?: string;
  }

  let {
    items,
    label = "Breadcrumbs",
    structuredData = false,
    overflow = "collapse",
    moreLabel = "More",
    class: className,
  }: Props = $props();
  const styles = $derived(breadcrumbs({ overflow }));
  const jsonLd = $derived(
    structuredData === false
      ? undefined
      : jsonLdScript(
          breadcrumbList(items, structuredData === true ? {} : { origin: structuredData.origin }),
        ),
  );
  let list = $state<HTMLOListElement>();
  let hidden = $state<readonly string[]>([]);
  let observer: RowCollapseObserver | undefined;
  const entries = $derived(rowEntries(items, overflow === "collapse" ? hidden : []));

  // The adapter owns the element and its lifecycle; the measuring and the fit
  // live in the portable overflow core (ADR 0053).
  $effect(() => {
    if (overflow !== "collapse" || list === undefined) return;
    const element = list;
    const active = untrack(() =>
      observeRowCollapse(element, {
        ids: () => items.map((item) => item.id),
        plan: (measure) => collapseBreadcrumbs(items, measure),
        onchange: (next) => (hidden = next),
      }),
    );
    observer = active;
    return () => {
      active.disconnect();
      observer = undefined;
      hidden = [];
    };
  });

  // Measure again after every render of a new trail or hidden set.
  $effect(() => {
    void items;
    void hidden;
    untrack(() => observer?.update());
  });
</script>

<nav aria-label={label} data-breadcrumbs class={styles.root({ class: className })}>
  <ol bind:this={list} data-overflow={overflow} class={styles.list()}>
    {#each entries as entry, index (entry.kind === "item" ? entry.item.id : "\u0000more")}
      {#if entry.kind === "more"}
        <li data-overflow-more class={styles.item()}>
          <DropdownMenu
            triggerLabel={moreLabel}
            contentLabel={`${label}: ${moreLabel}`}
            items={breadcrumbMenuItems(entry.items)}
            variant="ghost"
            size="sm"
          />
          <span aria-hidden="true" class={styles.separator()}>/</span>
        </li>
      {:else}
        {@const item = entry.item}
        <li class={styles.item()} data-overflow-item={overflow === "collapse" ? item.id : undefined}>
          {#if item.current}
            <span aria-current="page" class={styles.current()}>{item.label}</span>
          {:else if item.href !== undefined}
            <Link href={item.href} class={styles.link()}>{item.label}</Link>
          {:else}
            <span>{item.label}</span>
          {/if}
          {#if index < entries.length - 1}<span aria-hidden="true" class={styles.separator()}>/</span>{/if}
        </li>
      {/if}
    {/each}
  </ol>
  {#if jsonLd}{@html jsonLd}{/if}
</nav>
