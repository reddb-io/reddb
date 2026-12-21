<script lang="ts">
  import { Blockquote, Callout, CodeBlock, Highlight, Prose, type HighlightVariant, type Tone } from '@reddb-io/design-system/base'
  import { sqlGrammar } from './sql-grammar'

  let { kind, html, tone, title, cite, variant, language }: {
    kind: 'prose' | 'callout' | 'quote' | 'highlight' | 'code'
    language?: string
    html: string
    tone?: Tone
    title?: string
    cite?: string
    variant?: HighlightVariant
  } = $props()
</script>

<!-- Only checked-in guide content reaches this build-time renderer. -->
{#if kind === 'prose'}
  <!-- Prose gives h2 and h3 the same role. Keep the authored subhead one step below the section. -->
  <Prose class="reader-prose [&>h3]:text-body [&>h3]:font-bold">{@html html}</Prose>
{:else if kind === 'code'}
  <CodeBlock code={html} data-language={language} grammar={language === 'sql' ? sqlGrammar : undefined} toolbar={false} />
{:else if kind === 'callout'}
  <Callout {tone} {title}>{@html html}</Callout>
{:else if kind === 'quote'}
  <Blockquote attribution={title} {cite}>{@html html}</Blockquote>
{:else}
  <Highlight {variant} {tone}>{@html html}</Highlight>
{/if}
