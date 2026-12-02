/**
 * The longest delay a Node.js timer can wait: 2^31 - 1 ms, about 24.8 days. setTimeout and
 * setInterval replace a longer delay with 1 ms (with a TimeoutOverflowWarning), so every setting
 * that ends up in a timer (job timeouts, heartbeats, polling intervals) is limited to this.
 */
export const MAX_TIMER_MS = 2 ** 31 - 1;
