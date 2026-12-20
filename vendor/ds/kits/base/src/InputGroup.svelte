<!--
  InputGroup — one row of joined controls, such as an address bar: a leading
  Select, the Input that takes the rest of the row and a trailing Button.
  Each part keeps its own frame and the group's size; neighbours share an edge.
-->
<script lang="ts">
  import { setContext, type Snippet } from "svelte";
  import type { HTMLAttributes } from "svelte/elements";
  import { INPUT_GROUP_CONTEXT, type InputGroupContext } from "./core/input-group";
  import { inputGroup, type InputGroupSize } from "./input-group.variants";

  interface Props extends Omit<HTMLAttributes<HTMLDivElement>, "children" | "class" | "role"> {
    /** The accessible name of the row, such as `Request`. */
    label: string;
    /** `xs`, `sm`, `md` (default) or `lg`, each relative to Density. Every part takes it unless it names its own. */
    size?: InputGroupSize;
    /** Writes the field in the Code role's family, for a URL or a query; the field's own `mono` wins. */
    mono?: boolean;
    /** The group element for rare imperative access. */
    ref?: HTMLDivElement;
    /** Extra classes merged onto the row. */
    class?: string;
    /** The parts, in reading order: a Select, an Input, then a Button. */
    children?: Snippet;
  }

  let { label, size = "md", mono = false, ref = $bindable(), class: className, children, ...rest }: Props = $props();

  const styles = $derived(inputGroup({ size }));
  setContext<InputGroupContext>(INPUT_GROUP_CONTEXT, {
    get size() { return size; },
    get mono() { return mono; },
    get addon() { return styles.addon(); },
    get field() { return styles.field(); },
    get action() { return styles.action(); },
  });
</script>

<div {...rest} bind:this={ref} role="group" aria-label={label} data-input-group data-size={size} class={styles.root({ class: className })}>
  {@render children?.()}
</div>
