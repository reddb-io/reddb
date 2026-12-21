<script module lang="ts">
  import type { Snippet } from "svelte";

  export interface FaqItem {
    /** Stable value used by the open-questions contract. */
    value: string;
    /** The question, which labels its trigger. */
    question: string;
    /** The answer, rendered as the panel. */
    answer: Snippet;
    /**
     * The answer as plain text, for the `FAQPage` JSON-LD the Faq emits with `structuredData`;
     * an item without it is left out of the structured data.
     */
    answerText?: string;
    /** Whether the question cannot be opened. */
    disabled?: boolean;
  }
</script>

<script lang="ts">
 import type {FaqContract} from "../core/contracts/faq";
  import { assertNativeFaq } from "../core/native-faq";
  import { untrack } from "svelte";
  import {
    Accordion,
    Icon,
    type SectionHeadingLevel,
  } from "@reddb-io/design-system/base";
  import type { HTMLAttributes } from "svelte/elements";
  import JsonLd from "../primitives/JsonLd.svelte";
  import { warnSeo } from "../seo";
  import { faqPage } from "../structured-data";
  import ContentSection from "./ContentSection.svelte";
  import { faq } from "./content-discovery.variants";

  interface Props extends Omit<Omit<
    HTMLAttributes<HTMLElement>,
    "children" | "class" | "title" | "onchange"
  >, keyof FaqContract>, FaqContract {
    /**
     * Questions in display order; each `question` labels its trigger and its `answer` snippet
     * renders as the panel.
     */
    items: readonly FaqItem[];
    /** Called with the open question values after each change. */
    onvaluechange?: (value: readonly string[]) => void;
    /** Extra classes, merged over the section root's own. */
    class?: string;
  }

  let {
    title,
    interaction = "managed",
    description,
    level = 2,
    items,
    value = $bindable(),
    multiple = false,
    onvaluechange,
    structuredData = false,
    class: className,
    ...rest
  }: Props = $props();
  const accordionItems = $derived(
    items.map(({ value: itemValue, question, disabled }) => ({ value: itemValue, label: question, disabled })),
  );
  const styles = $derived(faq());
  const uid = $props.id();
  const native = $derived.by(() => {
    if (interaction === "native") assertNativeFaq(items, value !== undefined || onvaluechange !== undefined);
    return interaction === "native";
  });
  const structured = $derived(structuredData ? faqPage(items) : undefined);

  untrack(() => {
    if (!structuredData) return;
    const missing = items.filter((item) => !item.answerText?.trim()).map((item) => item.value);
    if (missing.length) {
      warnSeo("Faq", [`structuredData leaves out items without answerText: ${missing.join(", ")}`]);
    }
  });

  const current = $derived(value ?? []);
  const questionLevel = $derived(Math.min(level + 1, 6) as SectionHeadingLevel);

  function update(next: readonly string[]): void {
    value = [...next];
    onvaluechange?.(next);
  }
</script>

<ContentSection
  {...(rest as Record<string, unknown>)}
  data-faq
  {title}
  {description}
  {level}
  class={styles.root({ class: className })}
>
  {#if native}
    <div data-faq-native class={styles.native()}>
      {#each items as item (item.value)}
        <details name={multiple ? undefined : `${uid}-faq`} class={styles.nativeItem()}>
          <summary class={styles.nativeTrigger()}><span class={styles.nativeLabel()}>{item.question}</span><Icon icon="chevron-down" size="md" color="ink-muted" aria-hidden="true" class={styles.nativeIndicator()} /></summary>
          <div class={styles.nativeContent()}>{@render item.answer()}</div>
        </details>
      {/each}
    </div>
  {:else}
  <Accordion
    label={title}
    items={accordionItems}
    value={current}
    {multiple}
    headingLevel={questionLevel}
    hiddenUntilFound={true}
    onvaluechange={update}
    class={styles.accordion()}
    triggerClass={styles.trigger()}
    contentClass={styles.content()}
  >
    {#snippet children({ value: open })}
      {@const item = items.find((candidate) => candidate.value === open)}
      {#if item}{@render item.answer()}{/if}
    {/snippet}
  </Accordion>
  {/if}
  {#if structured}<JsonLd data={structured} placement="inline" />{/if}
</ContentSection>
