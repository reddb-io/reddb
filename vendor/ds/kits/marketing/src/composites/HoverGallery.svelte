<script module lang="ts">
  import type { Snippet } from "svelte";

  export interface HoverGalleryImage {
    src: string;
    alt: string;
    fit?: "cover" | "contain";
    focal?: string;
    ratio?: number;
    loading?: "eager" | "lazy";
  }

  interface HoverGalleryItemBase {
    /** Stable value shared by pointer and keyboard selection. */
    id: string;
    label: string;
    disabled?: boolean;
  }

  export type HoverGalleryItem = HoverGalleryItemBase & (
    | { image: HoverGalleryImage; content?: never }
    | { content: Snippet; image?: never }
  );
</script>

<script lang="ts">
 import type {HoverGalleryContract} from "../core/contracts/hovergallery";
  import { Tabs } from "@reddb-io/design-system/base";
  import type { HTMLAttributes } from "svelte/elements";
  import BackgroundImage from "../primitives/BackgroundImage.svelte";
  import { hoverGallery } from "./content-discovery.variants";

  interface Props extends Omit<Omit<HTMLAttributes<HTMLDivElement>, "children" | "class" | "onchange">, keyof HoverGalleryContract>, HoverGalleryContract {
    /**
     * Gallery entries in order: each has a stable `id`, a tab `label`, and either an `image` or a
     * `content` snippet shown while it is selected.
     */
    items: readonly HoverGalleryItem[];
    /** Called with the selected item value after each change, by pointer or keyboard. */
    onvaluechange?: (value: string) => void;
    /** Extra classes merged over the root element's own. */
    class?: string;
  }

  let {
    label,
    items,
    value = $bindable(""),
    orientation = "horizontal",
    onvaluechange,
    class: className,
    ...rest
  }: Props = $props();
  const tabItems = $derived(
    items.map(({ id, label: itemLabel, disabled }) => ({
      value: id,
      label: itemLabel,
      disabled,
    })),
  );
  const styles = $derived(hoverGallery());

  function notify(next: string): void {
    onvaluechange?.(next);
  }

  function selectFromPointer(event: PointerEvent): void {
    const target = event.target;
    const currentTarget = event.currentTarget;
    if (!(target instanceof Element) || !(currentTarget instanceof HTMLElement)) return;
    const tab = target.closest<HTMLElement>('[role="tab"]');
    if (!tab || !currentTarget.contains(tab) || tab.matches(":disabled") || tab.getAttribute("aria-disabled") === "true") return;
    const tabs = [...currentTarget.querySelectorAll<HTMLElement>('[role="tab"]')];
    const item = items[tabs.indexOf(tab)];
    if (!item || item.id === value) return;
    value = item.id;
    notify(item.id);
  }
</script>

<div
  {...rest}
  data-hover-gallery
  aria-label={label}
  class={styles.root({ class: className })}
  onpointerover={selectFromPointer}
>
  <Tabs
    {label}
    items={tabItems}
    size="sm"
    bind:value
    {orientation}
    onvaluechange={notify}
    class={styles.tabs()}
    contentClass={styles.panel()}
  >
    {#snippet children({ value: selected })}
      {@const item = items.find((candidate) => candidate.id === selected)}
      {#if item?.image}
        <BackgroundImage
          {...item.image}
          scrim="none"
          class="bg-elevation-raised-surface"
          data-hover-gallery-image
        />
      {:else if item?.content}
        {@render item.content()}
      {/if}
    {/snippet}
  </Tabs>
</div>
