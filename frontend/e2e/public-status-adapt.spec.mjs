import { expect, test } from '@playwright/test';

const check = { check_id: 'api', name: 'Public API', status: 'up', type: 'http', latency_ms: 42, last_check: Date.now() };
const buckets = [
  { start: Date.UTC(2026, 10, 28), end: Date.UTC(2026, 10, 29), uptime: .9, up: 9, total: 10 },
  { start: Date.UTC(2026, 10, 29), end: Date.UTC(2026, 10, 30), uptime: 1, up: 10, total: 10 },
];
const incident = { id: 'login', title: 'Sign-in delays', state: 'investigating', started_at: Date.now() - 60_000, resolved_at: null, checks: [], updates: [], duration_ms: 60_000, global: false };

async function mockPublicStatus(page, strip = buckets) {
  await page.routeWebSocket('**/api/v1/ws', () => {});
  await page.route('**/api/v1/**', async (route) => {
    const path = new URL(route.request().url()).pathname;
    const responses = {
      '/api/v1/status': { checks: [check], page: 0, total_checks: 1, has_more: false, agents: [], sections: [], maintenance: [] },
      '/api/v1/incidents': { incidents: [incident] },
      '/api/v1/incidents/login': { incident },
      '/api/v1/uptime': { checks: [{ check_id: 'api', buckets: strip, overall_uptime: .95 }] },
      '/api/v1/latency-points': { checks: [] },
      '/api/v1/checks/api/history': { check_id: 'api', name: 'Public API', history: [] },
      '/api/v1/checks/api/latency-sparkline': { check_id: 'api', points: [], agents: [], overall: { min_ms: null, avg_ms: null, max_ms: null } },
      '/api/v1/checks/api/incidents': { incidents: [] },
      '/api/v1/checks/api/uptime': { check_id: 'api', name: 'Public API', days: 1, buckets, overall_uptime: .95 },
      '/api/v1/sections': { sections: [] },
      '/api/v1/homepage/spacers': { spacers: [] },
    };
    await route.fulfill({ json: responses[path] ?? {} });
  });
}

test('keyboard selects a window independently of monitor navigation and returns focus from its dialog', async ({ page }, testInfo) => {
  await mockPublicStatus(page);
  await page.goto('/');
  const monitor = page.getByRole('button', { name: /^Public API/ });
  const history = page.getByRole('group', { name: 'Uptime history for Public API' });
  const segments = history.getByRole('button');
  await history.waitFor();
  await expect(segments).toHaveCount(2);
  await monitor.focus();
  // The strip is one Tab stop, landing on the newest segment.
  await page.keyboard.press('Tab');
  await expect(segments.nth(1)).toBeFocused();
  await expect(page.locator('.bar-tooltip')).toBeVisible();
  // The arrow keys are announced and shown, not left to be discovered.
  await expect(page.locator('.bar-tooltip')).toContainText('← → move · Enter opens details');
  const hintId = await history.getAttribute('aria-describedby');
  await expect(page.locator(`[id="${hintId}"]`)).toHaveText(/arrow keys move between time windows/);
  await page.keyboard.press('ArrowLeft');
  await expect(segments.nth(0)).toBeFocused();
  await page.screenshot({ path: testInfo.outputPath('segment-focus-desktop.png') });
  await page.keyboard.press('Enter');
  const dialog = page.getByRole('dialog', { name: 'Public API' });
  await expect(dialog.getByText('90.00%')).toBeVisible();
  await expect(dialog.getByRole('button', { name: 'Close' })).toBeFocused();
  await page.keyboard.press('Escape');
  await expect(dialog).toHaveCount(0);
  await expect(segments.nth(0)).toBeFocused();
  await expect(page.getByRole('combobox')).toHaveCount(0);
  await expect(page).not.toHaveURL(/#\/check\//);
  await monitor.click();
  await expect(page).toHaveURL(/#\/check\/api$/);
});

test.describe('touch', () => {
  test.use({ hasTouch: true, isMobile: true, viewport: { width: 320, height: 740 } });

  test('tapping a bar opens that window directly, without a picker or navigation', async ({ page }, testInfo) => {
    await mockPublicStatus(page);
    await page.goto('/');
    const history = page.getByRole('group', { name: 'Uptime history for Public API' });
    await history.getByRole('button').nth(1).tap();
    await expect(page.getByRole('dialog').getByText('100.00%')).toBeVisible();
    await expect(page.getByRole('combobox')).toHaveCount(0);
    await expect(page).not.toHaveURL(/#\/check\//);
    expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBe(320);
    await page.screenshot({ path: testInfo.outputPath('history-tap-mobile.png') });
    await page.getByRole('button', { name: 'Close' }).tap();
    await expect(page.getByRole('dialog')).toHaveCount(0);
  });

  // Ninety segments at phone width are ~2.5px each: too narrow to aim at, so a
  // press slides along the strip and lifting opens the window under it.
  const day = 86_400_000;
  const ninety = Array.from({ length: 90 }, (_, i) => {
    const start = Date.UTC(2026, 8, 1) + i * day;
    return i === 20
      ? { start, end: start + day, uptime: .5, up: 5, total: 10 }
      : { start, end: start + day, uptime: 1, up: 10, total: 10 };
  });

  // One CDP session per page: touch state lives in the session, so a fresh
  // session per event would lose the touch that touchStart began.
  const sessions = new WeakMap();
  async function touch(page, type, x, y) {
    if (!sessions.has(page)) sessions.set(page, await page.context().newCDPSession(page));
    await sessions.get(page).send('Input.dispatchTouchEvent', { type, touchPoints: type === 'touchEnd' ? [] : [{ x, y }] });
  }

  test('sliding along the strip scrubs to a segment and lifting opens it', async ({ page }, testInfo) => {
    await mockPublicStatus(page, ninety);
    await page.goto('/');
    const history = page.getByRole('group', { name: 'Uptime history for Public API' });
    await expect(history.getByRole('button')).toHaveCount(90);
    await history.scrollIntoViewIfNeeded();
    const box = await history.boundingBox();
    // The hit area reaches 44px even though the bars stay slim.
    expect(box.height).toBeGreaterThanOrEqual(44);
    const y = box.y + box.height / 2;
    const xOf = (i) => box.x + (box.width * (i + .5)) / 90;
    await touch(page, 'touchStart', xOf(80), y);
    const tip = page.locator('.bar-tooltip');
    await expect(tip).toContainText('Lift to open');
    for (const i of [60, 40, 25, 20]) await touch(page, 'touchMove', xOf(i), y + 6);
    const selectedDate = await page.evaluate((start) => new Intl.DateTimeFormat(undefined, {
      month: 'short', day: 'numeric', year: 'numeric',
    }).format(new Date(start)), ninety[20].start);
    await expect(tip.locator('.tt-date')).toHaveText(selectedDate);
    await expect(tip).toContainText('5/10 checks passed');
    // The tooltip sits above the strip, clear of the finger.
    expect((await tip.boundingBox()).y + (await tip.boundingBox()).height).toBeLessThan(box.y + 4);
    await page.screenshot({ path: testInfo.outputPath('scrub-mobile.png') });
    await touch(page, 'touchEnd');
    const dialog = page.getByRole('dialog', { name: 'Public API' });
    await expect(dialog.getByText('50.00%')).toBeVisible();
    await expect(dialog.locator('.figure', { hasText: 'attempts' }).locator('.fig-value')).toHaveText('10');
    await expect(page).not.toHaveURL(/#\/check\//);
  });

  test('sliding away from the strip cancels the scrub', async ({ page }) => {
    await mockPublicStatus(page, ninety);
    await page.goto('/');
    const history = page.getByRole('group', { name: 'Uptime history for Public API' });
    await history.scrollIntoViewIfNeeded();
    const box = await history.boundingBox();
    const y = box.y + box.height / 2;
    await touch(page, 'touchStart', box.x + box.width / 2, y);
    await touch(page, 'touchMove', box.x + box.width / 2 + 4, y);
    await touch(page, 'touchMove', box.x + box.width / 2, y + 160);
    await touch(page, 'touchEnd');
    await page.waitForTimeout(300);
    await expect(page.getByRole('dialog')).toHaveCount(0);
    await expect(page.locator('.bar-tooltip')).toHaveCount(0);
  });
});

test('range and live-update controls say what they affect', async ({ page }, testInfo) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await mockPublicStatus(page);
  await page.goto('/');
  const range = page.getByRole('group', { name: 'Uptime and incident history range' });
  await expect(range.getByRole('button', { name: '30d' })).toHaveAttribute('aria-pressed', 'true');
  await range.getByRole('button', { name: '7d' }).click();
  await expect(range.getByRole('button', { name: '7d' })).toHaveAttribute('aria-pressed', 'true');
  await expect(range.getByRole('button', { name: '30d' })).toHaveAttribute('aria-pressed', 'false');
  await expect(page.getByText('Resolved in the last 7 days. Open incidents always appear.')).toBeVisible();
  const live = page.locator('.public-live');
  await expect(live).toBeVisible();
  await expect(live).toHaveText(/Live updates|Connecting…|Updates paused/);
  expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBe(390);
  await page.screenshot({ path: testInfo.outputPath('clarify-mobile.png') });
});

test('detail pages name their real back destination and never claim a pass without attempts', async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await mockPublicStatus(page);
  await page.goto('/#/check/api');
  await expect(page.getByText('No results yet')).toBeVisible();
  await expect(page.getByText('Every attempt in this window passed.')).toHaveCount(0);
  // Deep link: there is no in-app history, so back lands on the status home.
  await page.getByRole('button', { name: 'All systems' }).click();
  await expect(page).toHaveURL(/#\/$/);
  await page.getByRole('button', { name: /^Public API/ }).click();
  await page.getByRole('button', { name: 'Back', exact: true }).click();
  await expect(page.getByRole('heading', { name: 'Services' })).toBeVisible();
  expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBe(390);
});

test('public artwork follows the date and ignores a saved console season', async ({ page }) => {
  await page.clock.setFixedTime(new Date(2026, 6, 15, 12));
  await page.addInitScript(() => localStorage.setItem('lightkeeper-seasonal-atmosphere-v1',
    JSON.stringify({ version: 1, mode: 'on', season: 'winter', holidayExtras: true })));
  await mockPublicStatus(page);
  await page.goto('/');
  const scene = (selector) => page.locator(selector).evaluate((el) => el.style.getPropertyValue('--scene'));
  await expect.poll(() => scene('.public-status-hero')).toContain('lighthouse-summer');
  await page.goto('/#/check/api');
  await expect.poll(() => scene('.public-route-masthead')).toContain('lighthouse-summer');
});

test('History is a direct destination from incident detail and supports back and reload', async ({ page }) => {
  await mockPublicStatus(page);
  await page.goto('/#/incident/login');
  await expect(page.getByRole('heading', { name: incident.title })).toBeVisible();
  const link = page.getByRole('link', { name: 'History', exact: true });
  await link.focus();
  await page.keyboard.press('Enter');
  const destination = page.getByRole('region', { name: 'Incident history' });
  await expect(page).toHaveURL(/#public-incidents$/);
  await expect(destination).toBeFocused();
  await expect(destination).toBeInViewport();
  await page.goBack();
  await expect(page.getByRole('heading', { name: incident.title })).toBeVisible();
  await page.goForward();
  await expect(destination).toBeFocused();
  await page.reload();
  await expect(destination).toBeFocused();
});

test('the uptime strip says it is interactive before any interaction, in the device\'s own words', async ({ browser }) => {
  for (const [opts, expected, hidden] of [
    [{ viewport: { width: 1280, height: 900 } }, /Hover a bar to see that window, or Tab to the strip and use ← →\. Click or press Enter for details\./, /Tap a bar/],
    [{ viewport: { width: 390, height: 844 }, hasTouch: true, isMobile: true }, /Tap a bar for details, or press and slide to browse\./, /Hover a bar/],
  ]) {
    const context = await browser.newContext(opts);
    const page = await context.newPage();
    await mockPublicStatus(page);
    await page.goto('/');
    const cue = page.locator('.public-strip-cue');
    await expect(cue).toBeVisible();
    // innerText, not textContent: the other device's wording is in the DOM but not shown.
    const shown = await cue.evaluate((e) => e.innerText);
    expect(shown).toMatch(expected);
    expect(shown).not.toMatch(hidden);
    await expect(cue).toHaveAttribute('aria-hidden', 'true');
    await expect(page.locator('.public-service-history .ubars[role="group"]').first()).toHaveAttribute('aria-describedby', /.+/);
    if (!opts.hasTouch) {
      // Follow the caption literally: Tab reaches the strip, ← moves, Enter opens.
      await page.getByRole('button', { name: /^Public API/ }).focus();
      await page.keyboard.press('Tab');
      const strip = page.getByRole('group', { name: 'Uptime history for Public API' });
      await expect(strip.locator('button:focus')).toHaveCount(1);
      await page.keyboard.press('ArrowLeft');
      await page.keyboard.press('Enter');
      await expect(page.getByRole('dialog')).toBeVisible();
    }
    await context.close();
  }
});

test('a group with a paused member says how many active monitors back its verdict', async ({ page }, testInfo) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await mockPublicStatus(page);
  let age = 10_000;
  const members = () => [
    { check_id: 'cdn', name: 'CDN', status: 'up', latency_ms: 20, last_check: Date.now() - age, cron: '*/30 * * * * *', group: 'Edge', uptime_24h: 1 },
    { check_id: 'dns', name: 'DNS', status: 'up', latency_ms: 9, last_check: Date.now() - age, cron: '*/30 * * * * *', group: 'Edge', uptime_24h: 1 },
    { check_id: 'lb', name: 'Load balancer', status: 'unknown', latency_ms: null, last_check: Date.now() - 86_400_000, cron: '*/30 * * * * *', group: 'Edge', enabled: false, uptime_24h: 1 },
  ];
  await page.route('**/api/v1/status*', (route) => route.fulfill({ json: {
    checks: members(), page: 0, total_checks: 3, has_more: false, agents: [], maintenance: [],
    sections: [{ name: 'Edge', checks: 3, degraded: 0, down: 0, paused: 1, status: 'up' }],
  } }));
  await page.route('**/api/v1/sections', (route) => route.fulfill({ json: { sections: [{ name: 'Edge', position: 0, collapsed: false, display: 'page' }] } }));
  await page.goto('/');
  await expect(page.getByRole('button', { name: /^Edge/ })).toContainText('3 monitors · 1 paused');
  await page.goto('/#/group/Edge');
  const banner = page.locator('.public-group-intro [role=status]');
  await expect(banner).toContainText('All active monitors operational · 2 active, 1 paused');
  await page.screenshot({ path: testInfo.outputPath('group-paused-mobile.png') });
  age = 3 * 3_600_000;
  await page.reload();
  await expect(banner).toContainText('Not reporting · 2 active, 1 paused');
  await expect(banner).toHaveClass(/stale/);
});

test('monitor detail footnotes its figures instead of explaining them up front', async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await mockPublicStatus(page);
  await page.goto('/#/check/api');
  const notes = page.locator('.figure-notes li');
  await expect(notes).toHaveCount(3);
  await expect(notes.first()).toContainText('Uptime is the share of this window');
  // The notes sit below the figures, not between them and the history.
  const figures = await page.locator('.figures').boundingBox();
  const first = await notes.first().boundingBox();
  expect(first.y).toBeGreaterThan(figures.y + figures.height);
  const describedBy = await page.locator('.figure').first().getAttribute('aria-describedby');
  await expect(page.locator(`[id="${describedBy}"]`)).toContainText('Uptime is the share');
});

test('a monitor opened from a group page still shows its name', async ({ page }) => {
  await mockPublicStatus(page);
  const all = [
    { ...check, check_id: 'api', name: 'Public API', group: null },
    { ...check, check_id: 'cdn', name: 'CDN', group: 'Edge' },
  ];
  await page.route('**/api/v1/status*', (route) => {
    const scoped = new URL(route.request().url()).searchParams.has('section');
    const checks = scoped ? all.filter((c) => c.group === 'Edge') : all;
    return route.fulfill({ json: { checks, page: 0, total_checks: checks.length, has_more: false, agents: [], maintenance: [],
      sections: [{ name: 'Edge', checks: 1, degraded: 0, down: 0, paused: 0, status: 'up' }] } });
  });
  await page.route('**/api/v1/sections', (route) => route.fulfill({ json: { sections: [{ name: 'Edge', position: 0, collapsed: false, display: 'page' }] } }));
  await page.goto('/#/group/Edge');
  await expect(page.getByRole('button', { name: /^CDN/ })).toBeVisible();
  // The user edits the URL to a monitor outside the group they were viewing.
  await page.evaluate(() => { location.hash = '#/check/api'; });
  await expect(page.locator('.public-status-detail h2').first()).toHaveText('Public API');
});

test('the segment tooltip keeps its date on one line and stays on screen near the right edge', async ({ page }) => {
  await mockPublicStatus(page);
  await page.setViewportSize({ width: 1280, height: 800 });
  await page.goto('/');
  // Longer windows have the longest labels (a date plus a time span).
  await page.getByRole('button', { name: '30d', exact: true }).first().click();
  const bars = page.locator('.ubars').first().locator('.ubar');
  const count = await bars.count();
  for (const i of [Math.floor(count * 0.8), Math.floor(count * 0.9), count - 1]) {
    await bars.nth(i).hover();
    const tip = page.locator('.bar-tooltip');
    await expect(tip).toBeVisible();
    const lines = await tip.locator('.tt-date').evaluate((el) => Math.round(el.getBoundingClientRect().height / parseFloat(getComputedStyle(el).lineHeight)));
    expect(lines).toBe(1);
    const box = await tip.boundingBox();
    expect(box.x).toBeGreaterThanOrEqual(0);
    expect(box.x + box.width).toBeLessThanOrEqual(1280);
  }
});
