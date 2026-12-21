<script module lang="ts">
export * from "../core/models/textrotate";
</script>

<!-- A text-specific rotating presentation over the canonical Carousel lifecycle. -->
<script lang="ts">
import type {TextRotatePhrase} from "../core/models/textrotate";
 import type {TextRotateContract} from "../core/contracts/textrotate";
  import { Carousel } from "@reddb-io/design-system/base";
  import type { HTMLAttributes } from "svelte/elements";
  import { textRotate } from "./decorative-motion.variants";

  interface Props extends Omit<Omit<HTMLAttributes<HTMLDivElement>, "children" | "class" | "onchange">, keyof TextRotateContract>, TextRotateContract {
    /** Called with the current phrase index after each change. */
    onvaluechange?: (index: number) => void;
    /** Extra classes merged over the root element's own. */
    class?: string;
  }

  const {
    label,
    phrases,
    initialIndex = 0,
    interval = 3000,
    onvaluechange,
    class: className,
    phraseClass,
    controlsClass,
    ...rest
  }: Props = $props();
  const styles = textRotate();

  function notify(index: number): void {
    onvaluechange?.(index);
  }
</script>

<Carousel
  {...rest}
  data-text-rotate
  {label}
  slides={phrases}
  {initialIndex}
  autoplay={phrases.length > 1}
  {interval}
  onvaluechange={notify}
  class={styles.root({ class: className })}
  viewportClass={styles.viewport()}
  slideClass={styles.phrase({ class: phraseClass })}
  {controlsClass}
/>
