<script module lang="ts">
  export type { PaginationPage } from "./core/pagination";
</script>

<script lang="ts">
  import {
    paginationPageRel,
    paginationStepHrefs,
    paginationSteps,
    validatePagination,
    type PaginationPage,
  } from "./core/pagination";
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
    /** Visible name of a Previous control before the pages (link with `rel="prev"` or button with `onpagechange`). */
    previousLabel?: string;
    /** Visible name of a Next control after the pages (link with `rel="next"` or button with `onpagechange`). */
    nextLabel?: string;
    /** Explicit Previous destination in link mode; defaults to the previous listed page's `href`. */
    previousHref?: string;
    /** Explicit Next destination in link mode; defaults to the next listed page's `href`. */
    nextHref?: string;
    /** Total number of pages, so Next disables on the last page when `pages` lists only a window. Defaults to the highest listed page. */
    pageCount?: number;
    /** Polite live text after the controls announcing the position, such as `Page 2 of 9`. */
    status?: string;
    /** Extra classes, merged over the root slot's own. */
    class?: string;
  }

  let {
    pages,
    label = "Pagination",
    onpagechange,
    previousLabel,
    nextLabel,
    previousHref,
    nextHref,
    pageCount,
    status,
    class: className,
  }: Props = $props();
  // A link page without an href is refused loudly (shared with React).
  const items = $derived.by(() => {
    validatePagination(pages, onpagechange !== undefined);
    return pages;
  });
  const steps = $derived(paginationSteps(items, pageCount));
  const stepHrefs = $derived(paginationStepHrefs(items, steps, { previousHref, nextHref }));
  const stepping = $derived(previousLabel !== undefined || nextLabel !== undefined);
  const styles = $derived(pagination({ stepped: stepping || status !== undefined }));
  const name = (item: PaginationPage) => item.current ? `Page ${item.page}, current page` : `Go to page ${item.page}`;
</script>

<nav aria-label={label} data-pagination class={styles.root({ class: className })}>
  {#if previousLabel !== undefined}
    {#if onpagechange}
      <button type="button" data-pagination-previous class={quietControl({ ink: "foreground", class: styles.page() })} disabled={steps.previous === null}
        onclick={() => steps.previous !== null && onpagechange?.(steps.previous)}>{previousLabel}</button>
    {:else if stepHrefs.previousHref}
      <Link href={stepHrefs.previousHref} rel="prev" data-pagination-previous class={quietControl({ ink: "foreground", class: styles.page() })}>{previousLabel}</Link>
    {:else}
      <span data-pagination-previous aria-disabled="true" class={styles.page()}>{previousLabel}</span>
    {/if}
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
            rel={paginationPageRel(item.page, steps)}
            aria-label={name(item)}
            aria-current={item.current ? "page" : undefined}
            class={quietControl({ ink: "foreground", class: styles.page() })}
          >{item.page}</Link>
        {/if}
      </li>
    {/each}
  </ul>
  {#if nextLabel !== undefined}
    {#if onpagechange}
      <button type="button" data-pagination-next class={quietControl({ ink: "foreground", class: styles.page() })} disabled={steps.next === null}
        onclick={() => steps.next !== null && onpagechange?.(steps.next)}>{nextLabel}</button>
    {:else if stepHrefs.nextHref}
      <Link href={stepHrefs.nextHref} rel="next" data-pagination-next class={quietControl({ ink: "foreground", class: styles.page() })}>{nextLabel}</Link>
    {:else}
      <span data-pagination-next aria-disabled="true" class={styles.page()}>{nextLabel}</span>
    {/if}
  {/if}
  {#if status !== undefined}<span aria-live="polite">{status}</span>{/if}
</nav>
