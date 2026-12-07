import { describe, expect, it } from 'vitest';
import { dayLabel, daysForRows, groupHistory, type HistoryItem } from './incidentHistory';

const at = (day: number, hour: number) => new Date(2026, 10, day, hour).getTime();
const item = (key: string, title: string, startedAt: number, resolved = true): HistoryItem => ({
  key,
  title,
  startedAt,
  resolvedAt: resolved ? startedAt + 60_000 : null,
  foldKey: title,
});

describe('groupHistory', () => {
  it('groups by local day, newest day and newest incident first', () => {
    const days = groupHistory([item('a', 'A', at(20, 9)), item('b', 'B', at(22, 8)), item('c', 'C', at(22, 18))]);
    expect(days.map((d) => d.count)).toEqual([2, 1]);
    expect(days[0].entries.map((e) => (e.kind === 'single' ? e.item.key : e.key))).toEqual(['c', 'b']);
  });

  it('folds three or more repeats on one day into one entry, placed at the newest', () => {
    const items = [
      item('x', 'Other', at(22, 20)),
      item('h1', 'h@h is down', at(22, 19)),
      item('y', 'Between', at(22, 15)),
      item('h2', 'h@h is down', at(22, 12)),
      item('h3', 'h@h is down', at(22, 9)),
    ];
    const [day] = groupHistory(items);
    expect(day.count).toBe(5);
    expect(day.entries.map((e) => e.kind)).toEqual(['single', 'repeat', 'single']);
    const fold = day.entries[1];
    expect(fold.kind === 'repeat' && fold.items.map((i) => i.key)).toEqual(['h1', 'h2', 'h3']);
  });

  it('leaves two repeats, other days, and open incidents unfolded', () => {
    const items = [
      item('a1', 'A', at(22, 10)),
      item('a2', 'A', at(22, 9)),
      item('a3', 'A', at(21, 9)),
      item('o', 'A', at(22, 11), false),
    ];
    const days = groupHistory(items);
    expect(days[0].entries.every((e) => e.kind === 'single')).toBe(true);
    expect(days[0].count).toBe(3);
  });
});

describe('daysForRows', () => {
  it('shows whole days until the row budget is met, and at least one day', () => {
    const days = groupHistory([
      ...Array.from({ length: 5 }, (_, i) => item(`a${i}`, `A${i}`, at(22, i + 1))),
      ...Array.from({ length: 5 }, (_, i) => item(`b${i}`, `B${i}`, at(21, i + 1))),
      item('c', 'C', at(20, 1)),
    ]);
    expect(daysForRows(days, 6)).toBe(2);
    expect(daysForRows(days, 1)).toBe(1);
    expect(daysForRows(days, 100)).toBe(3);
  });
});

describe('dayLabel', () => {
  const now = at(22, 15);
  it('names today and yesterday, and dates the rest', () => {
    expect(dayLabel(new Date(2026, 10, 22).getTime(), now)).toBe('Today');
    expect(dayLabel(new Date(2026, 10, 21).getTime(), now)).toBe('Yesterday');
    expect(dayLabel(new Date(2026, 10, 18).getTime(), now)).toMatch(/18/);
    expect(dayLabel(new Date(2025, 10, 18).getTime(), now)).toMatch(/2025/);
  });
});
