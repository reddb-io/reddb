import type { TerminalDemoLine, TerminalDemoAnswer } from "./models/terminaldemo";
const duration = (value: number, fallback: number) => Math.max(0, Number.isFinite(value) ? value : fallback);
/** Native timer ownership shared by the two Typing adapters. */
export function animateTyping(text: string, interval: number, delay: number, reduced: boolean, changed: (count: number) => void): () => void {
    let count = 0, timer: ReturnType<typeof setTimeout> | undefined, cancelled = false;
    changed(reduced ? text.length : 0);
    const reveal = () => { if (cancelled)
        return; changed(++count); if (count < text.length)
        timer = setTimeout(reveal, duration(interval, 50) || 1); };
    if (!reduced && text.length)
        timer = setTimeout(reveal, duration(delay, 0));
    return () => { cancelled = true; if (timer !== undefined)
        clearTimeout(timer); };
}
export interface TerminalSequenceState {
    chars: number[];
    current: number;
    answer: boolean;
}
/** Full content stays rendered; the sequence only reports which characters paint. */
export function animateTerminal(lines: readonly TerminalDemoLine[], answer: TerminalDemoAnswer | undefined, speed: number, delay: number, reduced: boolean, changed: (state: TerminalSequenceState) => void): () => void {
    let state: TerminalSequenceState = { chars: lines.map(line => reduced ? line.text.length : 0), current: reduced ? lines.length - 1 : -1, answer: reduced && answer !== undefined }, timer: ReturnType<typeof setTimeout> | undefined, cancelled = false;
    const emit = () => changed({ ...state, chars: [...state.chars] }), later = (fn: () => void, ms: number) => { timer = setTimeout(() => { if (!cancelled)
        fn(); }, duration(ms, 0)); };
    function line(index: number) { if (index >= lines.length) {
        if (answer)
            later(() => { state.answer = true; emit(); }, 200);
        return;
    } state.current = index; emit(); const current = lines[index]!; let count = 0; function reveal() { if (count >= current.text.length) {
        later(() => line(index + 1), current.pauseAfter ?? 0);
        return;
    } state.chars[index] = ++count; emit(); later(reveal, duration(speed, 18)); } reveal(); }
    emit();
    if (!reduced && lines.length)
        later(() => line(0), delay);
    return () => { cancelled = true; if (timer !== undefined)
        clearTimeout(timer); };
}
