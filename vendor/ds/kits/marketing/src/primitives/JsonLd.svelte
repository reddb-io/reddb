<!-- One schema.org JSON-LD block, serialized safely: caller text
     containing `</script` or `<!--` can neither close the element nor open a
     comment. Pure SSR output; it holds no state and runs no effect. -->
<script lang="ts">
 import type {JsonLdContract} from "../core/contracts/jsonld";
  import { jsonLdScript, type JsonLdDocument, type JsonLdNode } from "@reddb-io/design-system/base";
  import { untrack } from "svelte";
  import { warnSeo } from "../seo";
  import { jsonLdGraph, validateStructuredData } from "../structured-data";

  interface Props extends JsonLdContract {
  }

  const { data, placement = "head" }: Props = $props();
  const document = $derived<JsonLdDocument>(
    Array.isArray(data) ? jsonLdGraph(...(data as readonly JsonLdNode[])) : (data as JsonLdDocument),
  );
  const script = $derived(jsonLdScript(document));

  // Development only: name each schema rule the data breaks, during SSR too.
  untrack(() => warnSeo("JsonLd", validateStructuredData(document)));
</script>

<svelte:head>
  {#if placement === "head"}{@html script}{/if}
</svelte:head>

{#if placement === "inline"}{@html script}{/if}
