<script module lang="ts">
  export type { PaginationPage } from "./core/pagination";
</script>

<script lang="ts">
  import { paginationSteps, validatePagination, type PaginationPage } from "./core/pagination";
  import Link from "./Link.svelte";
  import { pagination } from "./pagination.variants";
  import { quietControl } from "./quiet-control.variants";

  interface Props {
    /**
     * The pages in display order; each carries its page number, an `href` when it is a link,
     * and `current` marks the page being viewed.
     */
    pages: readonly PaginationPage[];
    /** Accessible name of the navigation landmark; defaults to `Pagination`. */
    label?: string;
    /**
     * Reports the page a person chose. Given, every page is a button that calls it instead of a
     * link, for state-local pagers such as the Data `DataTable`.
     */
    onpagechange?: (page: number) => void;
    /** Visible name of a Previous button before the pages; with `onpagechange` only. Disabled on the first page. */
    previousLabel?: string;
    /** Visible name of a Next button after the pages; with `onpagechange` only. Disabled on the last page. */
    nextLabel?: string;
    /** Total number of pages, so Next disables on the last page when `pages` lists only a window. Defaults to the highest listed page. */
    pageCount?: number;
    /** Polite live text after the controls announcing the position, such as `Page 2 of 9`. */
    status?: string;
    /** Extra classes, merged over the root slot's own. */
    class?: string;
  }

  let { pages, label = "Pagination", onpagechange, previousLabel, nextLabel, pageCount, status,
    class: className }: Props = $props();
  // A link page without an href is refused loudly (shared with React).
  const items = $derived.by(() => {
    validatePagination(pages, onpagechange !== undefined);
    return pages;
  });
  const steps = $derived(paginationSteps(items, pageCount));
  const stepping = $derived(onpagechange !== undefined && (previousLabel !== undefined || nextLabel !== undefined));
  const styles = $derived(pagination({ stepped: stepping || status !== undefined }));
  const name = (item: PaginationPage) => item.current ? `Page ${item.page}, current page` : `Go to page ${item.page}`;
</script>

<nav aria-label={label} data-pagination class={styles.root({ class: className })}>
  {#if stepping && previousLabel !== undefined}
    <button type="button" data-pagination-previous class={quietControl({ ink: "foreground", class: styles.page() })} disabled={steps.previous === null}
      onclick={() => steps.previous !== null && onpagechange?.(steps.previous)}>{previousLabel}</button>
  {/if}
  <ul class={styles.list()}>
    {#each items as item (item.page)}
      <li>
        {#if onpagechange}
          <button type="button" aria-label={name(item)} aria-current={item.current ? "page" : undefined} class={quietControl({ ink: "foreground", class: styles.page() })}
            onclick={() => { if (!item.current) onpagechange?.(item.page); }}>{item.page}</button>
        {:else}
          <Link
            href={item.href ?? ""}
            aria-label={name(item)}
            aria-current={item.current ? "page" : undefined}
            class={quietControl({ ink: "foreground", class: styles.page() })}
          >{item.page}</Link>
        {/if}
      </li>
    {/each}
  </ul>
  {#if stepping && nextLabel !== undefined}
    <button type="button" data-pagination-next class={quietControl({ ink: "foreground", class: styles.page() })} disabled={steps.next === null}
      onclick={() => steps.next !== null && onpagechange?.(steps.next)}>{nextLabel}</button>
  {/if}
  {#if status !== undefined}<span aria-live="polite">{status}</span>{/if}
</nav>
