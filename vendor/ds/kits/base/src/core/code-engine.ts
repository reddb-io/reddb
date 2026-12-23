// A server (or a single-file distribution) can colour every language synchronously.
import { codeGrammar } from "./code-languages";
import type { EngineLanguage } from "./code-language-names";

export const initialEngine = codeGrammar;
export const fetchEngine = async (language: EngineLanguage) => codeGrammar(language)!;
