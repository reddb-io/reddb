<script module lang="ts">
export * from "../core/models/categorychip";
</script>

<!-- A counted category destination; navigation and filtering remain page-owned. -->
<script lang="ts">
import type {CategoryChipItem} from "../core/models/categorychip";
 import type {CategoryChipContract} from "../core/contracts/categorychip";
  import { quietControl } from "@reddb-io/design-system/base";
  import { Link } from "@reddb-io/design-system/base";
  import type { HTMLAnchorAttributes } from "svelte/elements";
  import { categoryChip } from "./editorial.variants";

  interface Props extends Omit<Omit<HTMLAnchorAttributes, "children" | "class" | "href">, keyof CategoryChipContract>, CategoryChipContract {
    /** Extra classes, merged over the link's own. */
    class?: string;
  }

  const {
    label,
    href,
    count,
    active = false,
    class: className,
    "aria-label": ariaLabel,
    ...rest
  }: Props = $props();
  const styles = $derived(categoryChip({ active }));
</script>

<Link
  {...rest}
  {href}
  data-category-chip
  data-category-chip-active={active ? "" : undefined}
  aria-current={active ? "page" : undefined}
  aria-label={ariaLabel ?? `${label}, ${count} ${count === 1 ? "article" : "articles"}`}
  class={quietControl({ ink: "foreground", selected: active, class: styles.root({ class: className }) })}
>
  <span>{label}</span>
  <span data-category-chip-count aria-hidden="true" class={styles.count()}>{count}</span>
</Link>
