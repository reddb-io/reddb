<script module lang="ts">
export * from "../core/models/megamenu";
</script>

<script lang="ts">
import type {MegamenuItem,MegamenuGroup,MegamenuPrimaryAction,MegamenuVariant} from "../core/models/megamenu";
 import type {MegamenuContract} from "../core/contracts/megamenu";
  import { quietControl } from "@reddb-io/design-system/base";
  import {
    Button,
    Heading,
    Link,
    NavigationMenu,
    type NavigationMenuOrientation,
    type NavigationMenuSize,
  } from "@reddb-io/design-system/base";
  import { megamenu, megamenuLayout } from "./megamenu.variants";

  interface Props extends MegamenuContract {
    /** Called with the open section after each change. */
    onvaluechange?: (value: string) => void;
    /** Extra classes merged onto the canonical flyout surface. */
    class?: string;
  }

  let {
    label = "Primary",
    items = [],
    groups = [],
    primaryAction,
    variant = "default",
    headingLevel,
    orientation = "horizontal",
    value = $bindable(""),
    onvaluechange,
    size = "lg",
    delayDuration = 200,
    skipDelayDuration = 300,
    class: classNameProp,
  }: Props = $props();

  const instanceId = $props.id();
  const className = $derived(megamenu({ variant, orientation, class: classNameProp }));
  const styles = $derived(megamenuLayout({ orientation }));
</script>

{#if variant === "mega"}
  <nav
    aria-label={label}
    data-megamenu-variant="mega"
    data-orientation={orientation}
    class={className}
  >
    <div data-megamenu-groups class={styles.groups()}>
      {#each groups as group (group.id)}
        {@const groupLabelId = `${instanceId}-${group.id}-label`}
        <section data-megamenu-group={group.id} aria-labelledby={groupLabelId} class={styles.group()}>
          {#if headingLevel}
            <Heading level={headingLevel} role="heading" id={groupLabelId} class={styles.groupLabel()}>{group.label}</Heading>
          {:else}
            <p id={groupLabelId} class={styles.groupLabel()}>{group.label}</p>
          {/if}
          <ul class={styles.links()}>
            {#each group.links as link (link.id)}
              <li>
                <Link
                  href={link.href}
                  aria-current={link.active ? "page" : undefined}
                  class={quietControl({ ink: "foreground", class: styles.link() })}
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

    {#if primaryAction}
      <div data-megamenu-region="primary-action" class={styles.action()}>
        <Button
          href={primaryAction.href}
          variant="primary"
          size="lg"
          data-megamenu-primary-action
          data-track={primaryAction["data-track"]}
          data-track-location={primaryAction["data-track-location"]}
          data-track-label={primaryAction["data-track-label"]}
          onclick={primaryAction.onselect}
        >{primaryAction.label}</Button>
      </div>
    {/if}
  </nav>
{:else}
  <NavigationMenu
    {label}
    {items}
    bind:value
    {onvaluechange}
    {orientation}
    {size}
    {delayDuration}
    {skipDelayDuration}
    class={className}
  />
{/if}
