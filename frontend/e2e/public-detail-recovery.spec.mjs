import { expect, test } from '@playwright/test';

// Monitor detail and the uptime-window dialog load several independent
// resources. One failing (or hanging) must cost only its own part, never show
// request internals, and be retryable in place.
const now = Date.now();
const check = { check_id: 'api', name: 'Public API', status: 'up', type: 'http', latency_ms: 42, last_check: now };
const buckets = [
  { start: now - 2 * 86_400_000, end: now - 86_400_000, uptime: .9, up: 9, total: 10 },
  { start: now - 86_400_000, end: now, uptime: 1, up: 10, total: 10 },
];
const series = {
  check_id: 'api', agents: [{ agent_id: 'edge-1', attempts: 20, up: 19, min_ms: 30, avg_ms: 41, max_ms: 90 }],
  overall: { attempts: 20, up: 19, min_ms: 30, avg_ms: 41, max_ms: 90 },
  points: Array.from({ length: 6 }, (_, i) => ({ timestamp: now - (6 - i) * 3_600_000, attempts: 4, up: 4, avg_latency_ms: 40 + i })),
};
const failure = { timestamp: now - 3_600_000, agent_id: 'edge-1', status: 'down', latency_ms: null, error: 'connection refused' };

/** `fail(path)` decides per request: a status code, 'hang', or undefined for success. */
async function mockDetail(page, fail = () => undefined) {
  await page.routeWebSocket('**/api/v1/ws', () => {});
  await page.route('**/api/v1/**', async (route) => {
    const url = new URL(route.request().url());
    const path = url.pathname;
    const outcome = fail(path, url);
    if (outcome === 'hang') return; // never answered
    if (outcome) return route.fulfill({ status: outcome, body: `${path} exploded: internal backend detail` });
    const responses = {
      '/api/v1/status': { checks: [check], page: 0, total_checks: 1, has_more: false, agents: [], sections: [], maintenance: [] },
      '/api/v1/incidents': { incidents: [] },
      '/api/v1/uptime': { checks: [{ check_id: 'api', buckets, overall_uptime: .95 }] },
      '/api/v1/latency-points': { checks: [] },
      '/api/v1/sections': { sections: [] },
      '/api/v1/homepage/spacers': { spacers: [] },
      '/api/v1/session': { authenticated: false, mode: 'standalone' },
      '/api/v1/checks/api/history': { check_id: 'api', name: 'Public API', history: url.searchParams.get('status') === 'down' ? [failure] : [] },
      '/api/v1/checks/api/latency-sparkline': series,
      '/api/v1/checks/api/incidents': { incidents: [] },
      '/api/v1/checks/api/uptime': { check_id: 'api', name: 'Public API', days: 1, buckets, overall_uptime: .95 },
    };
    await route.fulfill({ json: responses[path] ?? {} });
  });
}

const leak = /\/api\/v1|internal backend|exploded|503|500/;

test('monitor detail keeps what loaded when one part fails, and retries in place', async ({ page }, testInfo) => {
  await page.setViewportSize({ width: 390, height: 844 });
  let broken = true;
  await mockDetail(page, (path) => (broken && /latency-sparkline|checks\/api\/incidents/.test(path) ? 503 : undefined));
  await page.goto('/#/check/api');

  const notice = page.getByText('Some of this monitor’s history couldn’t be loaded: response times and incidents.');
  await expect(notice).toBeVisible();
  // Uptime still loaded; attempt counts are unknown, not zero.
  await expect(page.getByText('95.00%')).toBeVisible();
  await expect(page.locator('.figure', { hasText: 'attempts' }).locator('.fig-value')).toHaveText('—');
  await expect(page.getByText('Attempt results unavailable')).toBeVisible();
  await expect(page.locator('body')).not.toContainText(/No failures|Every attempt in this window passed|No results yet/);
  await expect(page.locator('body')).not.toContainText(leak);
  await page.screenshot({ path: testInfo.outputPath('detail-partial-mobile.png'), fullPage: true });

  broken = false;
  const retry = page.getByRole('button', { name: 'Retry', exact: true });
  await retry.focus();
  await page.keyboard.press('Enter');
  await expect(notice).toHaveCount(0);
  await expect(page.locator('.figure', { hasText: 'attempts' }).locator('.fig-value')).toHaveText('20');
  await expect(page.getByText('1 failed attempt')).toBeVisible();
  await expect(page.getByText('connection refused')).toBeVisible();
});

test('monitor detail with nothing loadable offers one plain retry', async ({ page }) => {
  let broken = true;
  await mockDetail(page, (path) => (broken && path.startsWith('/api/v1/checks/api/') ? 500 : undefined));
  await page.goto('/#/check/api');
  await expect(page.getByText('This monitor’s history couldn’t be loaded. Check your connection, then try again.')).toBeVisible();
  await expect(page.locator('body')).not.toContainText(leak);
  broken = false;
  await page.getByRole('button', { name: 'Retry', exact: true }).click();
  await expect(page.getByText('95.00%')).toBeVisible();
  await expect(page.getByText('couldn’t be loaded')).toHaveCount(0);
});

test('a hanging request times out instead of loading forever', async ({ page }) => {
  await page.clock.install();
  await mockDetail(page, (path) => (/latency-sparkline/.test(path) ? 'hang' : undefined));
  await page.goto('/#/check/api');
  await expect(page.getByText('Loading history…')).toBeVisible();
  await page.clock.runFor(12_500);
  await expect(page.getByText('Some of this monitor’s history couldn’t be loaded: response times.')).toBeVisible();
  await expect(page.getByText('95.00%')).toBeVisible();
});

test('uptime-window dialog shows the bar’s own counts even when its details fail', async ({ page }, testInfo) => {
  await page.setViewportSize({ width: 390, height: 844 });
  let broken = true;
  await mockDetail(page, (path, url) => (broken && url.searchParams.has('from') && /latency-sparkline|history/.test(path) ? 503 : undefined));
  await page.goto('/');
  await page.getByRole('group', { name: 'Uptime history for Public API' }).getByRole('button').last().click();
  const dialog = page.getByRole('dialog', { name: 'Public API' });
  await expect(dialog).toBeVisible();
  // The newest bar: 10 of 10 attempts, known without any request.
  await expect(dialog.getByText('100.00%')).toBeVisible();
  await expect(dialog.locator('.figure', { hasText: 'attempts' }).locator('.fig-value')).toHaveText('10');
  await expect(dialog.getByText('Some details for this window couldn’t be loaded: latency.')).toBeVisible();
  await expect(dialog).not.toContainText(leak);
  await page.screenshot({ path: testInfo.outputPath('window-dialog-partial-mobile.png') });

  // The opt-in attempt log fails on its own and offers its own retry.
  await dialog.getByRole('button', { name: /Every attempt/ }).click();
  await expect(dialog.getByText('Attempts couldn’t be loaded.')).toBeVisible();

  broken = false;
  await dialog.getByRole('button', { name: 'Try again' }).click();
  await expect(dialog.getByText('Attempts couldn’t be loaded.')).toHaveCount(0);
  await dialog.getByRole('button', { name: 'Retry', exact: true }).click();
  await expect(dialog.getByText('couldn’t be loaded')).toHaveCount(0);
  await expect(dialog.getByText('Latency across the window')).toBeVisible();
});
