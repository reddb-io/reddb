<script module lang="ts">
  import type { Snippet } from "svelte";

  export interface LogoCloudItem {
    /** Stable consumer-owned identity. */
    id: string;
    /** Required accessible name for the represented organization. */
    name: string;
    /** Caller-owned brand artwork; it is decorative beside the required name. */
    logo: Snippet;
    /** Optional native destination for an organization or customer story. */
    href?: string;
  }
</script>

<script lang="ts">
 import type {LogoCloudContract} from "../core/contracts/logocloud";
  import { quietControl } from "@reddb-io/design-system/base";
  import { GridList, Link, type GridListColumn } from "@reddb-io/design-system/base";
  import type { HTMLAttributes } from "svelte/elements";
  import { logoCloud } from "./logo-cloud.variants";

  interface Props extends Omit<Omit<HTMLAttributes<HTMLUListElement>, "children" | "class">, keyof LogoCloudContract>, LogoCloudContract {
    /**
     * Organizations to show, in order: each has an `id`, an accessible `name`, a `logo` snippet and
     * an optional `href` that makes the logo a link.
     */
    items: readonly LogoCloudItem[];
    /** Extra classes merged over the list root's own. */
    class?: string;
  }

  const { label, items, columns = 4, size = "md", class: className, ...rest }: Props = $props();
  const styles = $derived(logoCloud({ size }));
</script>

<GridList
  {...(rest as Record<string, unknown>)}
  data-logo-cloud
  data-size={size}
  aria-label={label}
  {columns}
  class={styles.root({ class: className })}
>
  {#each items as item (item.id)}
    <li data-logo-cloud-item data-logo-id={item.id} class={styles.item()}>
      {#if item.href}
        <Link
          href={item.href}
          aria-label={item.name}
          data-logo-cloud-link
          class={quietControl({ ink: "foreground", class: styles.target() })}
        >
          <span data-logo-cloud-mark aria-hidden="true" class={styles.mark()}>
            {@render item.logo()}
          </span>
        </Link>
      {:else}
        <div role="img" aria-label={item.name} data-logo-cloud-logo class={styles.target()}>
          <span data-logo-cloud-mark aria-hidden="true" class={styles.mark()}>
            {@render item.logo()}
          </span>
        </div>
      {/if}
    </li>
  {/each}
</GridList>
