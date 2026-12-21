<script module lang="ts">
export * from "../core/models/comparisontable";
</script>

<script lang="ts">
import type {ComparisonTableFeature,ComparisonTableCompetitor} from "../core/models/comparisontable";
 import type {ComparisonTableContract} from "../core/contracts/comparisontable";
  import { Table, type TableColumn, type TableRow } from "@reddb-io/design-system/base";
  import type { HTMLAttributes } from "svelte/elements";
  import { comparisonTable } from "./comparison-table.variants";

  interface Props extends Omit<Omit<HTMLAttributes<HTMLDivElement>, "children" | "class">, keyof ComparisonTableContract>, ComparisonTableContract {
    /** Extra classes, merged onto the root `<div>` wrapping the table. */
    class?: string;
  }

  const {
    caption,
    competitors,
    features,
    detailsLabel = "Feature",
    class: className,
    ...rest
  }: Props = $props();
  const styles = $derived(comparisonTable());
  const columns = $derived<readonly TableColumn[]>([
    { key: "__feature", header: detailsLabel },
    ...competitors.map((competitor) => ({ key: competitor.id, header: competitor.name })),
  ]);
  const rows = $derived<readonly TableRow[]>(features.map((feature) => ({
    __feature: feature.label,
    ...Object.fromEntries(
      competitors.map((competitor) => [competitor.id, competitor.values[feature.key] ?? ""]),
    ),
  })));
</script>

<div
  {...(rest as Record<string, unknown>)}
  data-comparison-table
  class={styles.root({ class: className })}
>
  <Table
    {caption}
    {columns}
    {rows}
    rowHeader="__feature"
    data-comparison-table-table
  />
</div>
