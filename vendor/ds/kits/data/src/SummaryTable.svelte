<script lang="ts">
  import { onMount, type Snippet } from "svelte";
  import type { SummaryTableContract } from "./core/contracts/summarytable";
  import DataTable from "./DataTable.svelte";
  import type { TableRow, TableRowKey, TableCellContext, TableBulkActionsContext } from "./table";
  import { type SummaryTier, observeSummary, summaryColumns, summaryStyles } from "./summary-table";
  interface Props extends SummaryTableContract {
    /** Custom content for a summary cell. */
    cell?: Snippet<[TableCellContext, SummaryTier]>;
    /** Commands for checked rows. */
    bulkActions?: Snippet<[TableBulkActionsContext]>;
    /** Activates a summary row. */
    onselect?: (key: TableRowKey, row: TableRow) => void;
    /** Reports changes to the checked rows. */
    onselectedrowschange?: (keys: readonly TableRowKey[]) => void;
    /** Additional root classes. */
    class?: string;
  }
  let { caption, columns, rows, rowKey, selectionMode, selectedRows, size, cell, bulkActions, onselect, onselectedrowschange, class: extra }: Props = $props();
  let root: HTMLDivElement;
  let tier = $state<SummaryTier>("wide");
  onMount(() => observeSummary(root, next => tier = next));
</script>

{#snippet adaptiveCell(context: TableCellContext)}
  {@render cell?.(context, tier)}
{/snippet}

<div bind:this={root} data-summary-table={tier} class={[summaryStyles.root, extra]}>
  <DataTable {caption} captionHidden columns={summaryColumns(columns, tier)} {rows} {rowKey} {selectionMode} {size}
    {selectedRows} cell={cell ? adaptiveCell : undefined} {bulkActions} {onselect} {onselectedrowschange} columnVisibility={false}
    summary class={summaryStyles.table} />
</div>
