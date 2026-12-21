/** Portable Typing properties shared by native adapters. */
export interface TypingContract {
    /** Text revealed by the primitive. */
    text: string;
    /** Milliseconds between revealed characters. */
    interval?: number;
    /** Milliseconds to wait before revealing the first character. */
    delay?: number;
    /** Show a terminal cursor after the revealed characters. */
    cursor?: boolean;
}
