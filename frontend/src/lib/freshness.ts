import type { Check } from './api';

/** Mirrors the backend's "three misses plus slack" rule for peers and agents:
 *  one late or dropped probe must not mark a monitor stale. */
const MISSES = 3;
const SLACK_MS = 60_000;
/** With no known schedule nothing can be called stale, but an observation
 *  older than this still gets its age shown, as information rather than a
 *  verdict. */
export const AGE_NOTE_MS = 15 * 60_000;

const DAY_MS = 86_400_000;
/** Search horizon for the next run. Covers "Feb 29 only" with room to spare;
 *  a schedule with no run inside it is treated as unknown. */
const HORIZON_MS = 8 * 366 * DAY_MS;

const MONTHS = ['JAN', 'FEB', 'MAR', 'APR', 'MAY', 'JUN', 'JUL', 'AUG', 'SEP', 'OCT', 'NOV', 'DEC'];
// The backend's `cron` crate numbers weekdays 1–7 from Sunday.
const WEEKDAYS = ['SUN', 'MON', 'TUE', 'WED', 'THU', 'FRI', 'SAT'];

interface Schedule {
  sec: Set<number>;
  min: Set<number>;
  hour: Set<number>;
  dom: Set<number>;
  month: Set<number>;
  dow: Set<number>;
  year: Set<number> | null;
}

function value(token: string, names: string[] | null, first: number): number {
  if (/^\d+$/.test(token)) return Number(token);
  const i = names?.indexOf(token.toUpperCase()) ?? -1;
  if (i < 0) throw new Error(token);
  return i + first;
}

/** One field: `*`, `?`, `n`, `a-b`, any of those with `/step`, comma lists,
 *  and month/weekday names. Anything else (L, W, #) throws: unknown. */
function field(text: string, lo: number, hi: number, names: string[] | null = null): Set<number> {
  const out = new Set<number>();
  for (const part of text.split(',')) {
    const [range, stepText, extra] = part.split('/');
    if (extra !== undefined || !range) throw new Error(part);
    const step = stepText === undefined ? 1 : Number(stepText);
    if (!Number.isInteger(step) || step < 1) throw new Error(part);
    let a: number;
    let b: number;
    if (range === '*' || range === '?') {
      [a, b] = [lo, hi];
    } else {
      const ends = range.split('-');
      if (ends.length > 2) throw new Error(part);
      a = value(ends[0], names, lo);
      // "5/15" means "from 5, every 15" to the end of the range.
      b = ends.length === 2 ? value(ends[1], names, lo) : stepText === undefined ? a : hi;
    }
    if (a < lo || b > hi || a > b) throw new Error(part);
    for (let v = a; v <= b; v += step) out.add(v);
  }
  return out;
}

/** Parses a schedule the way the coordinator does: the legacy `*\/60` is
 *  repaired to "every unit", five fields gain a leading seconds field, and a
 *  seventh field is a year. Null when the expression can't be read. */
export function parseCron(cron: string | null | undefined): Schedule | null {
  if (!cron?.trim()) return null;
  const fields = cron.trim().split(/\s+/);
  if (fields.length === 5) fields.unshift('0');
  if (fields.length !== 6 && fields.length !== 7) return null;
  // Same repair as CheckConfig::normalise_legacy_cron: seconds and minutes only.
  for (const i of [0, 1]) if (fields[i] === '*/60') fields[i] = '0';
  try {
    return {
      sec: field(fields[0], 0, 59),
      min: field(fields[1], 0, 59),
      hour: field(fields[2], 0, 23),
      dom: field(fields[3], 1, 31),
      month: field(fields[4], 1, 12, MONTHS),
      dow: field(fields[5], 1, 7, WEEKDAYS),
      year: fields[6] && fields[6] !== '*' ? field(fields[6], 1970, 2199) : null,
    };
  } catch {
    return null;
  }
}

/** The first scheduled run strictly after `after` (UTC, like the agents), or
 *  null if none falls within the horizon. Jumps a whole unit at a time, so a
 *  daily or yearly schedule costs a handful of steps, not one per second. */
export function nextRun(schedule: Schedule, after: number): number | null {
  let t = Math.floor(after / 1000) * 1000 + 1000;
  const limit = after + HORIZON_MS;
  while (t <= limit) {
    const d = new Date(t);
    const year = d.getUTCFullYear();
    const month = d.getUTCMonth();
    if (schedule.year && !schedule.year.has(year)) {
      t = Date.UTC(year + 1, 0, 1);
    } else if (!schedule.month.has(month + 1)) {
      t = Date.UTC(year, month + 1, 1);
    } else if (!schedule.dom.has(d.getUTCDate()) || !schedule.dow.has(d.getUTCDay() + 1)) {
      // Both day fields must match, as in the backend's cron crate.
      t = Date.UTC(year, month, d.getUTCDate() + 1);
    } else if (!schedule.hour.has(d.getUTCHours())) {
      t = Date.UTC(year, month, d.getUTCDate(), d.getUTCHours() + 1);
    } else if (!schedule.min.has(d.getUTCMinutes())) {
      t = Date.UTC(year, month, d.getUTCDate(), d.getUTCHours(), d.getUTCMinutes() + 1);
    } else if (!schedule.sec.has(d.getUTCSeconds())) {
      t += 1000;
    } else {
      return t;
    }
  }
  return null;
}

/** When a monitor last seen at `lastCheck` becomes stale: after its third
 *  missed scheduled run, plus slack. Null: the schedule is unknown, so no
 *  claim can be made. */
export function staleAt(cron: string | null | undefined, lastCheck: number): number | null {
  const schedule = parseCron(cron);
  if (!schedule) return null;
  let run: number | null = lastCheck;
  for (let i = 0; i < MISSES && run !== null; i++) run = nextRun(schedule, run);
  return run === null ? null : run + SLACK_MS;
}

export type Freshness = 'current' | 'stale' | 'aged';

/**
 * - `stale`: the schedule says observations should have arrived and haven't;
 *   the last status is no longer presented as current.
 * - `aged`: no readable schedule, so nothing can be called stale, but the
 *   observation is old enough that its age is worth showing.
 * - `current`: everything else, including paused monitors and ones that
 *   never reported (they have their own states).
 */
export function freshness(check: Pick<Check, 'enabled' | 'last_check' | 'cron'>, now: number): Freshness {
  if (check.enabled === false) return 'current';
  if (!Number.isFinite(check.last_check) || check.last_check <= 0) return 'current';
  const deadline = staleAt(check.cron, check.last_check);
  if (deadline !== null) return now > deadline ? 'stale' : 'current';
  return now - check.last_check > AGE_NOTE_MS ? 'aged' : 'current';
}

export function isStale(check: Pick<Check, 'enabled' | 'last_check' | 'cron'>, now: number): boolean {
  return freshness(check, now) === 'stale';
}
