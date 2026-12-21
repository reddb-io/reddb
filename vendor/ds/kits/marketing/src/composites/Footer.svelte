<script module lang="ts">
export * from "../core/models/footer";
</script>

<script lang="ts">
import type {FooterItem,FooterColumn,FooterVariant} from "../core/models/footer";
 import type {FooterContract} from "../core/contracts/footer";
  import { quietControl } from "@reddb-io/design-system/base";
  import { Container, Heading, Link, NavigationMenu } from "@reddb-io/design-system/base";
  import type { Snippet } from "svelte";
  import type { HTMLAttributes } from "svelte/elements";
  import { footer } from "./footer.variants";

  interface Props extends Omit<Omit<HTMLAttributes<HTMLElement>, "class">, keyof FooterContract>, FooterContract {
    /** Called with the open navigation section after each change. */
    onvaluechange?: (value: string) => void;
    /** Caller-owned brand or organization identity. */
    brand?: Snippet;
    /** Caller-owned lead capture or contact handoff beneath the organization identity. */
    lead?: Snippet;
    /** Caller-owned copyright, policy links, or regulatory copy. */
    legal?: Snippet;
    /** Extra classes, merged over the root `<footer>`'s own. */
    class?: string;
  }

  let {
    items = [],
    columns = [],
    variant = "default",
    label = "Footer",
    headingLevel,
    value = $bindable(""),
    onvaluechange,
    brand,
    lead,
    legal,
    class: className,
    ...rest
  }: Props = $props();

  const instanceId = $props.id();
  const styles = $derived(footer({ variant }));
</script>

<footer
  {...(rest as Record<string, unknown>)}
  data-footer
  data-footer-variant={variant}
  class={styles.root({ class: className })}
>
  <Container class={styles.container()}>
    <div class={styles.content()}>
      <div data-footer-region="brand" class={styles.brand()}>
        {@render brand?.()}
        {#if lead}<div data-footer-region="lead">{@render lead()}</div>{/if}
      </div>

      {#if variant === "mega" && columns.length > 0}
        <nav data-footer-region="navigation" aria-label={label} class={styles.navigation()}>
          <div data-footer-columns class={styles.columns()}>
            {#each columns as column (column.id)}
              {@const columnLabelId = `${instanceId}-${column.id}-footer-label`}
              <section data-footer-column={column.id} aria-labelledby={columnLabelId} class={styles.column()}>
                {#if headingLevel}
                  <Heading level={headingLevel} role="heading" id={columnLabelId} class={styles.columnLabel()}>{column.label}</Heading>
                {:else}
                  <p id={columnLabelId} class={styles.columnLabel()}>{column.label}</p>
                {/if}
                <ul class={styles.links()}>
                  {#each column.links as link (link.id)}
                    <li>
                      <Link
                        href={link.href}
                        aria-current={link.active ? "page" : undefined}
                        class={quietControl({ class: styles.link() })}
                        onclick={link.onselect}
                      >
                        <span>{link.label}</span>
                        {#if link.description !== undefined}
                          <span class={styles.description()}>{link.description}</span>
                        {/if}
                      </Link>
                    </li>
                  {/each}
                </ul>
              </section>
            {/each}
          </div>
        </nav>
      {:else if items.length > 0}
        <div data-footer-region="navigation" class={styles.navigation()}>
          <NavigationMenu {items} {label} bind:value {onvaluechange} orientation="vertical" />
        </div>
      {/if}
    </div>

    {#if legal}
      <div data-footer-region="legal" class={styles.legal()}>{@render legal()}</div>
    {/if}
  </Container>
</footer>
