<script module lang="ts">
export * from "../core/models/siteheader";
</script>

<script lang="ts">
import type {SiteHeaderItem,SiteHeaderVariant} from "../core/models/siteheader";
 import type {SiteHeaderContract} from "../core/contracts/siteheader";
  import { Button, Container, Drawer } from "@reddb-io/design-system/base";
  import type { Snippet } from "svelte";
  import type { HTMLAttributes } from "svelte/elements";
  import Megamenu, {
    type MegamenuGroup,
    type MegamenuPrimaryAction,
  } from "./Megamenu.svelte";
  import { siteHeader } from "./site-header.variants";

  interface Props extends Omit<Omit<HTMLAttributes<HTMLElement>, "class">, keyof SiteHeaderContract>, SiteHeaderContract {
    /** Called with the open navigation section after each change. */
    onvaluechange?: (value: string) => void;
    /** Caller-owned brand or home link. */
    brand?: Snippet;
    /** Caller-owned actions, such as sign-in or a locale selector. */
    actions?: Snippet;
    /** Extra classes merged onto the root `header` element. */
    class?: string;
  }

  let {
    items = [],
    groups = [],
    primaryAction,
    variant = "default",
    label = "Primary",
    value = $bindable(""),
    onvaluechange,
    delayDuration = 200,
    skipDelayDuration = 300,
    brand,
    actions,
    drawerLabel = "Menu",
    drawerNavLabel,
    class: className,
    ...rest
  }: Props = $props();

  const styles = $derived(siteHeader({ variant }));
  const instanceId = $props.id();
  const drawerId = `${instanceId}-drawer`;
  const mobileNavLabel = $derived(drawerNavLabel ?? `${label} mobile`);
  let drawerOpen = $state(false);

  /** A destination chosen in the drawer is a navigation: the drawer steps aside for it. */
  function closeOnDestination(event: MouseEvent): void {
    if (event.target instanceof Element && event.target.closest("a[href]")) drawerOpen = false;
  }
</script>

<header
  {...(rest as Record<string, unknown>)}
  data-site-header
  class={styles.root({ class: className })}
>
  <Container class={styles.container()}>
    <div data-site-header-region="brand" class={styles.brand()}>{@render brand?.()}</div>

    {#if items.length > 0 || (variant === "mega" && groups.length > 0)}
      <div data-site-header-region="navigation" class={styles.navigation()}>
        <Megamenu
          {items}
          variant={variant === "compact" ? "default" : variant}
          {groups}
          {primaryAction}
          {label}
          bind:value
          {onvaluechange}
          {delayDuration}
          {skipDelayDuration}
        />
      </div>
    {/if}

    <div data-site-header-region="actions" class={styles.actions()}>{@render actions?.()}</div>

    {#if variant !== "default"}
      <Button
        variant="secondary"
        size="sm"
        data-site-header-drawer-trigger
        aria-controls={drawerId}
        aria-haspopup="dialog"
        aria-expanded={drawerOpen}
        class={styles.drawerTrigger()}
        onclick={() => (drawerOpen = true)}
      >{drawerLabel}</Button>
    {/if}
  </Container>

  {#if variant !== "default"}
    <!-- The Base Drawer owns the scrim, the surface, the close control and focus. -->
    <Drawer
      bind:open={drawerOpen}
      id={drawerId}
      side="right"
      title={label}
      data-site-header-drawer
      class={styles.drawer()}
    >
      <!-- svelte-ignore a11y_click_events_have_key_events, a11y_no_static_element_interactions -->
      <!-- Delegation only: the links keep their own keyboard activation, which the browser reports as this same click. -->
      <div class="contents" onclick={closeOnDestination}>
        <Megamenu
          items={variant === "compact" ? items : []}
          variant={variant === "compact" ? "default" : "mega"}
          orientation="vertical"
          {groups}
          {primaryAction}
          label={mobileNavLabel}
          bind:value
          {onvaluechange}
          {delayDuration}
          {skipDelayDuration}
        />
      </div>
    </Drawer>
  {/if}
</header>
