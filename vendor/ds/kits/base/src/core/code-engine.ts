// `#base/code-engine` outside a browser build: every language is at hand, so
// the server's HTML is already coloured. A browser build takes
// code-engine.browser.ts instead, which fetches them on demand.
import { codeGrammar } from "./code-languages";

export type CodeEngine = typeof codeGrammar;

/** What colours a language before anything is fetched. */
export const initialEngine: CodeEngine | undefined = codeGrammar;

export const fetchEngine = (): Promise<CodeEngine> => Promise.resolve(codeGrammar);
