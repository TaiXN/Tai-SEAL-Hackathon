/** Exponential backoff có jitter và trần tối đa. attempt bắt đầu từ 0. */
export function backoffDelay(attempt, { initialDelayMs, maxDelayMs, factor, jitter }, rand = Math.random) {
  const base = Math.min(maxDelayMs, initialDelayMs * factor ** attempt);
  const spread = base * jitter;
  const delay = base - spread + rand() * 2 * spread;
  return Math.max(0, Math.min(maxDelayMs, Math.round(delay)));
}
