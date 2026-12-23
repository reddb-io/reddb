<!-- Preformatted source with a canonical Button copy affordance. -->
<script lang="ts">
  import { untrack } from "svelte";
  import type { HTMLAttributes } from "svelte/elements";
  import Button from "./Button.svelte";
  import { copyCodeSource, observeCodeOverflow } from "./core/code-block";
  import { codeHighlight, isCodeColoured, loadCodeEngine } from "./core/code-highlight";
  import { codeBlockHtml } from "./core/code-html";
  import { checkCodeColors, checkStyles } from "./core/development";
  import {
    CODE_TOKEN_CLASSES,
    codeBlock,
    codeMatchRanges,
    codeTokens,
    markCodeTokens,
    type CodeRange,
    type CodeTokenizer,
  } from "./code-block.variants";

  interface Props extends Omit<HTMLAttributes<HTMLDivElement>, "class"> {
    /** Exact source shown and copied; whitespace is never normalised. */
    code: string;
    /**
     * The code's language, shown in the toolbar and used to highlight it: `sql` (with RedDB's own
     * commands), `json`, `typescript`, `javascript`, `bash`, `rust`, `python`, `go`, `xml`, `css`, `yaml`
     * or `toml`, or a common name for one (`ts`, `TypeScript`, `shell`, `html`). Any other label
     * shows as written over plain text. SQL and JSON are built in; a browser
     * downloads the others only when it has to colour one the server did not.
     */
    language?: string;
    /**
     * A synchronous tokenizer of your own (a Data Kit `CodeFieldGrammar` fits), for a language the DS
     * does not highlight; it wins over `language`. Highlighting happens during render, on the server too,
     * so the prerendered HTML is already highlighted. `false` keeps the code plain whatever its label.
     */
    grammar?: CodeTokenizer | false;
    /** Show non-selectable, decorative line numbers in the faint ink. */
    lineNumbers?: boolean;
    /** Draw no frame and no radius, for a block that fills a well whose ground and edges are already drawn. */
    flush?: boolean;
    /** Show the toolbar (the language and the copy Button). Off, for a pane that already offers copy beside the code. */
    toolbar?: boolean;
    /**
     * Marks every match of a literal search (ASCII letters ignore case) in the Highlight's mark
     * fill. `codeMatchRanges` gives the same matches, for a "2 of 5" count.
     */
    query?: string;
    /** Marks these spans (UTF-16 offsets, in order, not overlapping) instead of a query's matches. */
    highlight?: readonly CodeRange[];
    /** The match emphasised as current (bold over a warning underline) and scrolled into view. */
    currentMatch?: number;
    /** Accessible and visible copy labels. */
    copyLabel?: string;
    /** Label shown and announced after the code is copied. Defaults to `Copied`. */
    copiedLabel?: string;
    /** Retry label announced if clipboard access fails. Defaults to `Copy failed. Try again.`. */
    copyErrorLabel?: string;
    /**
     * Accessible name of the scrolling code region, announced when a keyboard user tabs into a
     * block too wide to show at once. Defaults to `<language> code`, or `Code sample` without one.
     */
    regionLabel?: string;
    /** Extra classes merged onto the code block root. */
    class?: string;
  }

  const {
    code,
    language,
    grammar,
    lineNumbers = false,
    flush = false,
    toolbar = true,
    query,
    highlight,
    currentMatch,
    copyLabel = "Copy code",
    copiedLabel = "Copied",
    copyErrorLabel = "Copy failed. Try again.",
    regionLabel,
    class: className,
    ...rest
  }: Props = $props();

  let copyState = $state<"idle" | "copied" | "failed">("idle");
  let request = 0;
  const copyText = $derived(copyState === "copied" ? copiedLabel : copyState === "failed" ? copyErrorLabel : copyLabel);
  const slots = $derived(codeBlock({ flush, toolbar }));
  let version = $state(0);
  const active = $derived.by(() => {
    version;
    return codeHighlight("CodeBlock", language, grammar, code);
  });
  const initialLanguage = untrack(() => active.pending);
  const tokens = $derived(codeTokens(code, active.grammar));
  const ranges = $derived(highlight ?? codeMatchRanges(code, query ?? ""));
  const html = $derived(codeBlockHtml(
    markCodeTokens(tokens, ranges, currentMatch),
    !active.grammar && !ranges.length,
    (kind, current) => slots.match({ class: [CODE_TOKEN_CLASSES[kind], current ? slots.current() : undefined] }),
  ));
  const lineNumbersText = $derived(code.split("\n").map((_, index) => index + 1).join("\n"));

  // A block wider than its column scrolls, and a keyboard user can only scroll
  // what they can focus (WCAG 2.1.1). The <pre> becomes a named, focusable
  // region only while it overflows, so a block that fits adds no tab stop. The
  // server renders the fitting state and the measurement runs after hydration,
  // so the markup never mismatches.
  let pre = $state<HTMLPreElement>();
  let overflowing = $state(false);
  const name = $derived(regionLabel ?? (language ? `${language} code` : "Code sample"));

  // SQL and JSON are built in; the other languages arrive when a block needs
  // them. One the server already coloured needs nothing until it changes, and
  // one that can be searched will, so it asks ahead.
  $effect(() => {
    html;
    if (!active.pending || (active.pending === initialLanguage && isCodeColoured(pre) && query === undefined && !highlight)) return;
    let mounted = true;
    void loadCodeEngine(active.pending).then((loaded) => { if (mounted && loaded) version++; });
    return () => { mounted = false; };
  });

  $effect(() => {
    tokens;
    checkStyles("CodeBlock", pre);
    checkCodeColors("CodeBlock", pre?.querySelector("code"));
  });

  $effect(() => {
    code;
    copyState = "idle";
    request++;
    return () => { request++; };
  });

  $effect(() => {
    code;
    active;
    const element = pre;
    if (!element) return;
    return observeCodeOverflow(element, value => { overflowing = value; });
  });

  // The current match scrolls into view inside the block, never the page around it.
  $effect(() => {
    currentMatch;
    ranges;
    const mark = pre?.querySelector<HTMLElement>("[data-code-match-current]");
    if (!pre || !mark) return;
    const box = pre.getBoundingClientRect(), at = mark.getBoundingClientRect();
    if (at.left < box.left || at.right > box.right) pre.scrollLeft += at.left - box.left - box.width / 2;
    if (at.top < box.top || at.bottom > box.bottom) pre.scrollTop += at.top - box.top - box.height / 2;
  });

  async function copyCode(): Promise<void> {
    const current = ++request;
    const copied = await copyCodeSource(code);
    if (current === request) copyState = copied ? "copied" : "failed";
  }
</script>

<div {...rest} data-code-block data-code-block-copied-label={copiedLabel}
  data-code-block-copy-error-label={copyErrorLabel} data-code-block-region-label={name}
  class={slots.root({ class: className })}>
  {#if toolbar}
    <div class={slots.toolbar()}>
      {#if language}
        <span data-code-block-language class={slots.language()}>{language}</span>
      {:else}
        <span aria-hidden="true"></span>
      {/if}
      <Button
        data-code-block-copy
        variant="secondary"
        size="sm"
        done={copyState === "copied"}
        aria-label={copyText}
        onclick={copyCode}
      >
        <span aria-live="polite">{copyText}</span>
      </Button>
    </div>
  {/if}
  <!-- svelte-ignore hydration_html_changed (the server knows every language; its colours stay until the code changes) -->
  <!-- svelte-ignore a11y_no_noninteractive_tabindex (an overflowing block is a named region that must be keyboard-scrollable) -->
  <pre
    bind:this={pre}
    class={slots.pre({ class: lineNumbers ? "flex" : undefined })}
    tabindex={overflowing ? 0 : undefined}
    role={overflowing ? "region" : undefined}
    aria-label={overflowing ? name : undefined}
    data-code-block-overflowing={overflowing ? "true" : undefined}>{#if lineNumbers}<span aria-hidden="true" class={slots.gutter()}>{lineNumbersText}</span>{/if}<code class={slots.code()}>{@html html}</code></pre>
</div>
