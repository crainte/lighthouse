/** Shapes the public incident history for reading: by day, newest first, with
 *  a monitor's repeated failures on one day folded into one entry. Every
 *  incident stays reachable; folding only changes how many rows it costs. */

export type HistoryItem = {
  key: string;
  title: string;
  startedAt: number;
  resolvedAt: number | null;
  /** Items that share this key and day can fold together. */
  foldKey: string;
};

export type HistoryEntry<T extends HistoryItem> =
  | { kind: 'single'; item: T }
  /** Newest first. Only resolved incidents fold: an open one is always its own row. */
  | { kind: 'repeat'; key: string; title: string; items: T[] };

export type HistoryDay<T extends HistoryItem> = {
  key: string;
  /** Local midnight that starts the day. */
  start: number;
  entries: HistoryEntry<T>[];
  /** Incidents, not rows. */
  count: number;
};

/** Fewer repeats than this read fine as separate rows. */
export const FOLD_AT = 3;

function dayStart(ts: number): number {
  const d = new Date(ts);
  return new Date(d.getFullYear(), d.getMonth(), d.getDate()).getTime();
}

export function groupHistory<T extends HistoryItem>(items: readonly T[], foldAt = FOLD_AT): HistoryDay<T>[] {
  const sorted = [...items].sort((a, b) => b.startedAt - a.startedAt);
  const days: HistoryDay<T>[] = [];
  const byDay = new Map<number, T[]>();
  for (const item of sorted) {
    const start = dayStart(item.startedAt);
    let list = byDay.get(start);
    if (!list) {
      list = [];
      byDay.set(start, list);
      days.push({ key: String(start), start, entries: [], count: 0 });
    }
    list.push(item);
  }
  for (const day of days) {
    const list = byDay.get(day.start) ?? [];
    day.count = list.length;
    const folds = new Map<string, T[]>();
    for (const item of list) {
      if (item.resolvedAt == null) continue;
      const group = folds.get(item.foldKey) ?? [];
      group.push(item);
      folds.set(item.foldKey, group);
    }
    const placed = new Set<string>();
    for (const item of list) {
      const group = item.resolvedAt == null ? undefined : folds.get(item.foldKey);
      if (group && group.length >= foldAt) {
        // The fold sits where its newest member would have.
        if (placed.has(item.foldKey)) continue;
        placed.add(item.foldKey);
        day.entries.push({ kind: 'repeat', key: `${day.key}:${item.foldKey}`, title: item.title, items: group });
      } else {
        day.entries.push({ kind: 'single', item });
      }
    }
  }
  return days;
}

/** How many leading days to show before "Show earlier": whole days until at
 *  least `rows` rows, always at least one day. */
export function daysForRows<T extends HistoryItem>(days: readonly HistoryDay<T>[], rows = 12): number {
  let shown = 0;
  let total = 0;
  for (const day of days) {
    if (shown > 0 && total >= rows) break;
    total += day.entries.length;
    shown += 1;
  }
  return shown;
}

/** "Today", "Yesterday", "Sat, Nov 23", or with the year when it isn't this one. */
export function dayLabel(start: number, now = Date.now()): string {
  const today = dayStart(now);
  if (start === today) return 'Today';
  // Midnight-to-midnight can be 23 or 25 hours across a DST change.
  if (start === dayStart(today - 12 * 3_600_000)) return 'Yesterday';
  const d = new Date(start);
  const options: Intl.DateTimeFormatOptions = { weekday: 'short', month: 'short', day: 'numeric' };
  if (d.getFullYear() !== new Date(now).getFullYear()) options.year = 'numeric';
  return new Intl.DateTimeFormat(undefined, options).format(d);
}
