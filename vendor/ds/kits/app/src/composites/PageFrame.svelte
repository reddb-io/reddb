<!--
  PageFrame — canonical application page container owning outer padding,
  archetype max-width (`settings` | `list` | `dashboard` | `detail`),
  breadcrumb + single-h1 PageHeading header band, Density-scaled sibling Card
  rhythm, and optional right-hand inspector rail.
-->
<script lang="ts">
  import type { Snippet } from "svelte";
  import type { HTMLAttributes } from "svelte/elements";
  import { Breadcrumbs, ControlGroup } from "@reddb-io/design-system/base";
  import type { PageFrameContract } from "../core/contracts/pageframe";
  import PageHeading from "./PageHeading.svelte";
  import { pageFrame } from "./page-frame.variants";

  interface Props
    extends PageFrameContract,
      Omit<HTMLAttributes<HTMLDivElement>, keyof PageFrameContract | "class" | "title" | "children"> {
    /** Custom header context replacing the generated Breadcrumbs trail. */
    context?: Snippet;
    /** Page-level trailing actions or status badges rendered on the right edge of PageHeading. */
    actions?: Snippet;
    /** Main page sections (Cards, DataTables, Charts), spaced automatically by layout rhythm. */
    children?: Snippet;
    /** Optional secondary inspector column rendered beside main content in `layout="detail"`. */
    aside?: Snippet;
    /** Extra classes merged onto the outer PageFrame root. */
    class?: string;
  }

  let {
    title,
    description,
    layout = "settings",
    breadcrumbs,
    breadcrumbsLabel = "Breadcrumb",
    context: customContext,
    actions: headerActions,
    children,
    aside,
    class: className,
    ...rest
  }: Props = $props();

  const slots = $derived(pageFrame({ layout, hasAside: Boolean(aside) }));
</script>

<div
  {...(rest as Record<string, unknown>)}
  data-page-frame
  data-page-layout={layout}
  class={slots.root({ class: className })}
>
  <div class={slots.inner()}>
    <header data-page-frame-header class={slots.header()}>
      <PageHeading {title} {description}>
        {#snippet context()}
          {#if customContext}
            {@render customContext()}
          {:else if breadcrumbs && breadcrumbs.length > 0}
            <Breadcrumbs items={breadcrumbs} label={breadcrumbsLabel} />
          {/if}
        {/snippet}
        {#snippet actions()}
          {#if headerActions}
            <ControlGroup label={`${title} actions`} size="sm">
              {@render headerActions()}
            </ControlGroup>
          {/if}
        {/snippet}
      </PageHeading>
    </header>

    <div data-page-frame-body class={slots.body()}>
      {#if aside}
        <div data-page-frame-main class={slots.main()}>
          {@render children?.()}
        </div>
        <aside data-page-frame-aside aria-label={`${title} details`} class={slots.aside()}>
          {@render aside()}
        </aside>
      {:else}
        {@render children?.()}
      {/if}
    </div>
  </div>
</div>
