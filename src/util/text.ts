/**
 * Free text (error messages) with every NUL character replaced by U+FFFD, the Unicode
 * replacement character. PostgreSQL can't store NUL in text, and every backend stores the same
 * text, so stores and the broker pass error messages through this.
 */
export function withoutNul(text: string): string {
  return text.includes("\0") ? text.replaceAll("\0", "\uFFFD") : text;
}
