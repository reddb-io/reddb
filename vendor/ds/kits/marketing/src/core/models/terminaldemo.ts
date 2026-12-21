export type TerminalDemoLineKind = "muted" | "prompt" | "ask" | "plain";
export interface TerminalDemoLine {
    kind: TerminalDemoLineKind;
    text: string;
    pauseAfter?: number;
}
export interface TerminalDemoAnswer {
    title: string;
    body: string;
}
