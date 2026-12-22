import type { CodeEngine } from "./code-engine";

/** Nothing yet: a page downloads the languages only when a block needs them. */
export const initialEngine: CodeEngine | undefined = undefined;

// The only mention of the languages here, so a bundler gives them a chunk of their own.
export const fetchEngine = (): Promise<CodeEngine> => import("./code-languages").then((module) => module.codeGrammar);
