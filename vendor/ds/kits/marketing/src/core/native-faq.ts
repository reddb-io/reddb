/** Native browser disclosure is deliberately uncontrolled and has no disabled trigger state. */
export function assertNativeFaq(items: readonly { disabled?: boolean }[], controlled: boolean): void {
  if (controlled || items.some(item => item.disabled)) {
    throw new Error('Faq interaction="native" requires uncontrolled, enabled questions. Use interaction="managed" for value, callbacks or disabled items.');
  }
}
