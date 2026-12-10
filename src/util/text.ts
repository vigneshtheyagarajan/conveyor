/**
 * Free text (error messages) with every NUL character replaced by U+FFFD, the Unicode
 * replacement character. PostgreSQL can't store NUL in text, and every backend stores the same
 * text, so stores and the broker pass error messages through this.
 */
export function withoutNul(text: string): string {
  return text.includes("\0") ? text.replaceAll("\0", "\uFFFD") : text;
}

/**
 * The longest error text stored for a job (UTF-8 bytes). A failure's message is kept twice (the
 * job's last error and its history), and a worker controls it, so it is bounded: longer text is
 * cut and marked, not refused, because refusing a failure would leave the job running until its
 * lease expires.
 */
export const MAX_ERROR_BYTES = 8 * 1024;

const TRUNCATED = " [truncated]";

/** At most `maxBytes` UTF-8 bytes of `text`, cut at a character boundary and marked when cut. */
export function truncateUtf8(text: string, maxBytes: number, marker = TRUNCATED): string {
  if (Buffer.byteLength(text) <= maxBytes) return text;
  const budget = Math.max(0, maxBytes - Buffer.byteLength(marker));
  let bytes = 0;
  let end = 0;
  for (const ch of text) {
    // Iterating a string yields whole code points, so a surrogate pair is never split.
    const size = Buffer.byteLength(ch);
    if (bytes + size > budget) break;
    bytes += size;
    end += ch.length;
  }
  return text.slice(0, end) + marker;
}

/** Error text as every backend stores it (and the broker reports it): no NUL, at most MAX_ERROR_BYTES. */
export function storedErrorText(text: string): string {
  return truncateUtf8(withoutNul(text), MAX_ERROR_BYTES);
}

/** The most characters of a refused value an error message shows. */
export const MAX_SHOWN_CHARS = 64;

/**
 * A refused value as an error message shows it: as it is (numbers, short strings, true, null),
 * objects and arrays as JSON, and anything longer than MAX_SHOWN_CHARS cut there, with its length,
 * so a hostile value can't make the answer as long as the request.
 */
export function shown(value: unknown): string {
  let text: string;
  if (value === null || typeof value !== "object") text = String(value);
  else {
    try {
      text = JSON.stringify(value) ?? String(value);
    } catch {
      text = Object.prototype.toString.call(value);
    }
  }
  return text.length > MAX_SHOWN_CHARS ? `${text.slice(0, MAX_SHOWN_CHARS)}... (${text.length} characters)` : text;
}
