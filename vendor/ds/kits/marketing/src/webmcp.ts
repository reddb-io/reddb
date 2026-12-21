/** A tool offered by the current page through the experimental WebMCP API. */
export interface WebMcpTool {
  name: string;
  description: string;
  inputSchema: Record<string, unknown>;
  annotations?: {
    readOnlyHint?: boolean;
    untrustedContentHint?: boolean;
    consequentialHint?: boolean;
  };
  execute: (input: unknown, options?: { signal?: AbortSignal }) => Promise<unknown>;
}

export interface WebMcpContext {
  registerTool(tool: WebMcpTool, options: { signal: AbortSignal }): void | Promise<void>;
}

/** Feature detect the document API before loading application tools. */
export function getWebMcpContext(document: Document): WebMcpContext | undefined {
  const context = (document as Document & { modelContext?: WebMcpContext }).modelContext;
  return typeof context?.registerTool === "function" ? context : undefined;
}

/** Register a page's tools for the lifetime controlled by its host application. */
export async function registerWebMcpTools(
  context: WebMcpContext,
  tools: readonly WebMcpTool[],
  lifetime: AbortController,
): Promise<void> {
  if (lifetime.signal.aborted) return;

  try {
    await Promise.all(tools.map(async (tool) => {
      if (!lifetime.signal.aborted) {
        await context.registerTool(tool, { signal: lifetime.signal });
      }
    }));
  } catch (error) {
    lifetime.abort();
    throw error;
  }
}
