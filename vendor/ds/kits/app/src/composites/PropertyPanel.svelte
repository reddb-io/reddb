<script lang="ts">
  import type { Snippet } from "svelte";
  import { Card, DescriptionList } from "@reddb-io/design-system/base";
  import type { PropertyPanelContract } from "../core/contracts/propertypanel";
  import { operational } from "../operational.variants";

  interface Props extends PropertyPanelContract {
    /** Caller-owned panel actions. */
    actions?: Snippet;
    /** Additional root classes. */
    class?: string;
  }
  let {
    title,
    items,
    description,
    actions,
    class: className,
  }: Props = $props();
  const s = operational();
</script>

<Card
  data-property-panel
  role="region"
  aria-label={title}
  {title}
  {description}
  headerActions={actions}
  class={className}
>
  <DescriptionList
    gap="sm"
    class={s.properties()}
    items={items.map((item) => ({
      term: item.label,
      detail: String(item.value),
    }))}
  />
</Card>
