<script module lang="ts">
  import { arrangements, NAVBAR_LOGO_SYMBOL_PX, NAVBAR_PRODUCT_SYMBOL_PX, navbarLogo } from "./core/navbar";
  import type { NavbarLink, NavbarCollapse, NavbarAlign } from "./core/navbar";
  export { arrangements, NAVBAR_ALIGNMENTS, NAVBAR_COLLAPSE, type NavbarLink, type NavbarLogo, type NavbarCollapse, type NavbarAlign, type NavbarArrangements } from "./core/navbar";
</script>

<script lang="ts">
  import type { NavbarContract } from "./core/contracts/navbar";
  import { onDestroy, untrack, type Snippet } from "svelte";
  import { navigationDisclosure } from "./navigation";
  import Button from "./Button.svelte";
  import Icon from "./Icon.svelte";
  import Link from "./Link.svelte";
  import Logo from "./Logo.svelte";
  import { navbar } from "./navbar.variants";
  import { quietControl } from "./quiet-control.variants";

  interface Props extends NavbarContract {
    /** Called with the next open state. */
    onopenchange?: (open: boolean) => void;
    /** Custom identity rendered in place of the standard Logo in both arrangements. */
    brand?: Snippet;
    /** Inline controls alongside the identity, present in both arrangements. */
    leading?: Snippet;
    /**
     * Trailing slot for controls such as a search field or account menu, rendered in the rail and
     * in the compact panel.
     */
    actions?: Snippet;
    /** Extra classes, merged over the root slot's own. */
    class?: string;
  }

  let {
    links = [],
    collapse = "responsive",
    align = "start",
    open = $bindable(false),
    onopenchange,
    label = "Main",
    menuLabel = "Menu",
    logo = false,
    product,
    brand,
    leading,
    actions,
    class: className,
  }: Props = $props();

  const uid = $props.id();
  const panelId = `${uid}-menu`;
  let root: HTMLElement | undefined = $state();
  const styles = $derived(navbar({ collapse, align, open, leading: Boolean(leading) }));
  const shown = $derived(arrangements(collapse));
  const mark = $derived(navbarLogo(logo));
  const hasMenu = $derived(links.length > 0 || actions !== undefined);

  const disclosure = navigationDisclosure(() => setOpen(false));
  onDestroy(() => disclosure?.destroy());
  $effect(() => { if (open && hasMenu && shown.compact) untrack(() => disclosure?.open()); });

  function currentValue(link: NavbarLink): NavbarLink["current"] | undefined {
    if (link.current === true || link.active) return "page";
    return link.current || undefined;
  }

  function setOpen(next: boolean): void {
    if (open === next) return;
    open = next;
    onopenchange?.(next);
  }

  function dismiss(): void {
    if (!open) return;
    setOpen(false);
    root?.querySelector<HTMLButtonElement>("[data-navbar-toggle]")?.focus();
  }

  $effect(() => {
    const element = root;
    if (!open || !hasMenu || !shown.compact || element === undefined) return;
    const onkeydown = (event: KeyboardEvent): void => {
      if (event.key === "Escape") dismiss();
    };
    element.addEventListener("keydown", onkeydown);
    return () => element.removeEventListener("keydown", onkeydown);
  });
</script>

{#snippet identity()}
  <div data-navbar-region="brand" class={styles.brand()}>
    {#if brand}
      {@render brand()}
    {:else if mark?.href !== undefined}
      <Logo href={mark.href} label={mark.label} on={mark.on} onclick={mark.onselect} layout={product ? "symbol" : undefined} size={product ? NAVBAR_PRODUCT_SYMBOL_PX : NAVBAR_LOGO_SYMBOL_PX} class={styles.logo()} />
    {:else if mark}
      <Logo on={mark.on} layout={product ? "symbol" : undefined} size={product ? NAVBAR_PRODUCT_SYMBOL_PX : NAVBAR_LOGO_SYMBOL_PX} class={styles.logo()} />
    {/if}{#if product && !brand}<span data-navbar-product class={styles.product()}>{product}</span>{/if}{#if leading}<div data-navbar-leading class={styles.leading()}>{@render leading()}</div>{/if}
  </div>
{/snippet}

<nav
  bind:this={root}
  aria-label={label}
  data-navbar
  data-navbar-align={align}
  data-navbar-collapse={collapse}
  class={styles.root({ class: className })}
>
  {#if shown.rail}
    <div data-navbar-arrangement="rail" class={styles.rail()}>
      {@render identity()}
      {#if links.length > 0}
        <ul data-navbar-region="links" class={styles.links()}>
          {#each links as link (link.id)}
            <li class={styles.item()}>
              {#if link.disabled && link.href !== undefined}
                <a aria-disabled="true" data-navbar-link={link.id} class={quietControl({ class: styles.link() })}>{link.label}</a>
              {:else if link.href !== undefined}
                <Link
                  href={link.href}
                  aria-current={currentValue(link)}
                  data-navbar-link={link.id}
                  class={quietControl({ class: styles.link() })}
                  onclick={link.onselect}
                >{link.label}</Link>
              {:else}
                <Button
                  variant="ghost"
                  disabled={link.disabled}
                  aria-current={currentValue(link)}
                  data-navbar-link={link.id}
                  class={styles.link()}
                  onclick={link.onselect}
                >{link.label}</Button>
              {/if}
            </li>
          {/each}
        </ul>
      {/if}
      <div data-navbar-region="actions" class={styles.actions()}>{@render actions?.()}</div>
    </div>
  {/if}

  {#if shown.compact}
    <div data-navbar-arrangement="compact" class={styles.compact()}>
      {@render identity()}
      {#if hasMenu}
        <Button
          variant="ghost"
          class={styles.toggle()}
          data-navbar-toggle
          aria-label={menuLabel}
          aria-expanded={open}
          aria-controls={panelId}
          onclick={() => setOpen(!open)}
        ><Icon icon="menu" size="text" aria-hidden="true" />{menuLabel}</Button>
      {/if}
    </div>
    {#if hasMenu}
      <div id={panelId} data-navbar-panel hidden={!open} class={styles.panel()}>
        {#if links.length > 0}
          <ul data-navbar-region="links" class={styles.panelLinks()}>
            {#each links as link (link.id)}
              <li>
                {#if link.disabled && link.href !== undefined}
                  <a aria-disabled="true" data-navbar-link={link.id} class={quietControl({ class: styles.panelLink() })}>{link.label}</a>
                {:else if link.href !== undefined}
                  <Link
                    href={link.href}
                    aria-current={currentValue(link)}
                    data-navbar-link={link.id}
                    class={quietControl({ class: styles.panelLink() })}
                    onclick={() => {
                      link.onselect?.();
                      setOpen(false);
                    }}
                  >{link.label}</Link>
                {:else}
                  <Button
                    variant="ghost"
                    disabled={link.disabled}
                    aria-current={currentValue(link)}
                    data-navbar-link={link.id}
                    class={styles.panelLink()}
                    onclick={() => {
                      link.onselect?.();
                      setOpen(false);
                    }}
                  >{link.label}</Button>
                {/if}
              </li>
            {/each}
          </ul>
        {/if}
        <div data-navbar-region="actions" class={styles.actions()}>{@render actions?.()}</div>
      </div>
    {/if}
  {/if}
</nav>
