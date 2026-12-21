<!-- Dependency-free JSON inspection using the Data Kit TreeView interaction contract. -->
<script module lang="ts">
  export { buildJsonTree, dottedPath } from "./viewer-tree";
  export type { ViewerTreeNode } from "./viewer-tree";
  export type { JsonTreeSize } from "./json-tree.variants";
</script>

<script lang="ts">
  import type { JsonTreeContract } from "./core/contracts/jsontree";
  import TreeView from "./TreeView.svelte";
  import { buildJsonTree } from "./viewer-tree";
  import { JSON_TREE_ROW_SIZE, jsonTree } from "./json-tree.variants";

  interface Props extends JsonTreeContract {
    /** Reports the expanded paths after a node opens or closes. */
    onexpandedchange?: (expanded: readonly string[]) => void;
    /** Receives the exact dotted path stored on the newly selected node. */
    onselectedchange?: (path: string) => void;
    /** Extra classes, merged onto the wrapper `div` around the tree. */
    class?: string;
  }

  let {
    value,
    label = "JSON tree",
    expanded,
    onexpandedchange,
    selected,
    onselectedchange,
    size = "xs",
    class: className = "",
  }: Props = $props();

  function reportExpanded(next: readonly string[]): void {
    onexpandedchange?.(next);
  }

  function reportSelected(path: string | null): void {
    if (path === null) return;
    onselectedchange?.(path);
  }

  const nodes = $derived(buildJsonTree(value));
</script>

<div data-json-tree class={jsonTree({ size, class: className })}>
  <TreeView
    {label}
    {nodes}
    size={JSON_TREE_ROW_SIZE[size]}
    {expanded}
    onexpandedchange={reportExpanded}
    {selected}
    onselectedchange={reportSelected}
    renamable={false}
    reorderable={false}
  />
</div>
