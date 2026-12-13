import { expect, test } from '@playwright/test';

// A busy month on a real install: one monitor flapping all day, several
// failing together, and weeks of older incidents. The history reads by day,
// folds the flapping, and keeps every incident one click away.
const HOUR = 3_600_000;
const DAY = 24 * HOUR;
const today = new Date();
today.setHours(12, 0, 0, 0);
const noon = today.getTime();

const resolved = (id, title, startedAt, minutes, checkId = id) => ({
  id, title, state: 'resolved', started_at: startedAt, resolved_at: startedAt + minutes * 60_000,
  duration_ms: minutes * 60_000, global: false, acknowledged: true, updates: [],
  checks: [{ check_id: checkId, source: 'origin' }],
});

const open = {
  id: 'open-now', title: 'Gateway is down', state: 'investigating', started_at: noon - HOUR, resolved_at: null,
  duration_ms: HOUR, global: false, acknowledged: true, updates: [], checks: [{ check_id: 'gw', source: 'origin' }],
};
const flapping = Array.from({ length: 5 }, (_, i) => resolved(`hh-${i}`, 'h@h is down', noon - DAY + i * HOUR, 3 + i, 'hh'));
const together = ['WAN primary', 'WAN backup'].map((name, i) => resolved(`wan-${i}`, `${name} is down`, noon - 2 * DAY, 12, `wan-${i}`));
// Ten older single incidents, one per day.
const older = Array.from({ length: 10 }, (_, i) => resolved(`old-${i}`, `Old incident ${i}`, noon - (4 + i) * DAY, 2));
const incidents = [open, ...flapping, ...together, ...older];

const names = { gw: 'Gateway', hh: 'h@h', 'wan-0': 'WAN primary', 'wan-1': 'WAN backup', ...Object.fromEntries(older.map((o) => [o.id, o.title])) };

async function mock(page) {
  let requestedLimit = null;
  await page.routeWebSocket('**/api/v1/ws', () => {});
  await page.route('**/api/v1/**', async (route) => {
    const url = new URL(route.request().url());
    if (url.pathname === '/api/v1/incidents' && url.searchParams.has('since')) {
      requestedLimit = Number(url.searchParams.get('limit'));
      return route.fulfill({ json: { incidents } });
    }
    const responses = {
      '/api/v1/status': { checks: Object.entries(names).map(([check_id, name]) => ({ check_id, name, status: 'up', latency_ms: 40, last_check: Date.now() })), page: 0, total_checks: 1, has_more: false, agents: [], sections: [], maintenance: [] },
      '/api/v1/incidents': { incidents: [open] },
      '/api/v1/uptime': { checks: [] },
      '/api/v1/latency-points': { checks: [] },
      '/api/v1/sections': { sections: [] },
      '/api/v1/homepage/spacers': { spacers: [] },
      [`/api/v1/incidents/${flapping[2].id}`]: { incident: flapping[2] },
    };
    await route.fulfill({ json: responses[url.pathname] ?? {} });
  });
  return () => requestedLimit;
}

test('incident history reads by day, folds repeats, and reveals earlier days on request', async ({ page }, testInfo) => {
  await page.setViewportSize({ width: 390, height: 844 });
  const limit = await mock(page);
  await page.goto('/');
  const history = page.locator('#public-incidents');
  await expect(history.getByRole('heading', { name: /Today/ })).toBeVisible();
  // The whole range is asked for, not the first 50.
  expect(limit()).toBeGreaterThanOrEqual(1000);

  // The open incident is its own row, with its state.
  await expect(history.getByRole('link', { name: /Gateway is down.*investigating/i })).toBeVisible();
  // Five failures of one monitor yesterday are one row that opens to all five.
  await expect(history.getByRole('heading', { name: /Yesterday\s*5 incidents/ })).toBeVisible();
  const fold = history.locator('details', { hasText: 'h@h is down' });
  await expect(fold.locator('summary')).toContainText('5 times');
  await expect(history.getByRole('link', { name: /h@h is down/ })).toHaveCount(0);
  // Monitors failing together stay separate rows, side by side.
  await expect(history.getByRole('link', { name: /WAN primary is down/ })).toBeVisible();
  await expect(history.getByRole('link', { name: /WAN backup is down/ })).toBeVisible();
  // A monitor already named by the title isn't repeated as a chip.
  await expect(history.locator('.history-monitor')).toHaveCount(0);
  expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBe(390);
  await history.screenshot({ path: testInfo.outputPath('history-by-day-mobile.png') });

  // Older days wait behind one button; revealing them moves focus to the first.
  const more = history.getByRole('button', { name: /^Show \d+ earlier incidents$/ });
  await expect(more).toBeVisible();
  await expect(history.getByRole('link', { name: 'Old incident 9' })).toHaveCount(0);
  await more.focus();
  await page.keyboard.press('Enter');
  await expect(history.getByRole('link', { name: /Old incident 9/ })).toBeVisible();
  await expect(more).toHaveCount(0);
  await expect(page.locator(':focus')).toHaveClass(/history-day-title/);

  // Keyboard opens the fold and follows an occurrence's permalink.
  await fold.locator('summary').focus();
  await page.keyboard.press('Enter');
  await expect(fold.getByRole('link')).toHaveCount(5);
  await fold.getByRole('link').nth(2).focus();
  await page.keyboard.press('Enter');
  await expect(page).toHaveURL(new RegExp(`#/incident/${flapping[2].id}$`));
});
