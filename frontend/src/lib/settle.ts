/** Public detail views fetch several independent resources. These helpers let
 *  each one fail (or hang) on its own, so a single slow endpoint never leaves
 *  a visitor staring at "Loading…" or a raw request error. */

/** Rejects if `promise` has not settled within `ms`. The request itself keeps
 *  running; callers ignore late results through their own cancellation flag. */
export function withTimeout<T>(promise: Promise<T>, ms = 12_000): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('timed out')), ms);
    promise.then(
      (value) => {
        clearTimeout(timer);
        resolve(value);
      },
      (error: unknown) => {
        clearTimeout(timer);
        reject(error);
      },
    );
  });
}

/** "a", "a and b", "a, b and c" — for naming what could not be loaded. */
export function listParts(parts: readonly string[]): string {
  if (parts.length <= 1) return parts[0] ?? '';
  return `${parts.slice(0, -1).join(', ')} and ${parts.at(-1)}`;
}
