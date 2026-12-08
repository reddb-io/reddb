// Portable integration seams. Importing them never loads a renderer.
export { watchToasterAttention } from "./core/toaster-dom";
export { createToastQueue } from "./core/toast-queue";
export { isEventFromModal } from "./core/modal";
export { warnA11y, hasAccessibleName } from "./core/a11y";
export { enhanceCodeBlocks } from "./core/enhance-code-blocks";
export { collectionSearchParams, searchChoices, requestChoices, type CollectionSearch, type SearchResult } from "./core/choice-search";
