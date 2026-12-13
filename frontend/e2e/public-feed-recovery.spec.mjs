import { expect, test } from '@playwright/test';

const now = Date.now();
const hiddenId = 'internal-check-6b76';
const incident = {
  id: 'login', title: 'Sign-in delays', state: 'investigating', started_at: now - 900_000,
  resolved_at: null, duration_ms: 900_000, global: false, acknowledged: true,
  checks: [{ check_id: hiddenId, source: 'origin' }],
  updates: [{ id: 'update', state: 'investigating', created_at: now - 300_000, author: 'operator', body: 'Some users are waiting longer to sign in.' }],
};

async function mockStatus(page, { list, status = () => 200, detail = () => 200, latency = () => 42, socket = () => {} }) {
  await page.routeWebSocket('**/api/v1/ws', socket);
  await page.route('**/api/v1/**', async (route) => {
    const url = new URL(route.request().url());
    if (url.pathname === '/api/v1/incidents' && url.searchParams.has('since')) return list(route);
    const responses = {
      '/api/v1/status': { checks: [{ check_id: 'api', name: 'Public API', status: 'up', latency_ms: latency(), last_check: now - 120_000 }], page: 0, total_checks: 1, has_more: false, agents: [], sections: [], maintenance: [] },
      '/api/v1/incidents/login': { incident },
      '/api/v1/incidents': { incidents: [] },
      '/api/v1/alerts': { alerts: [] },
      '/api/v1/uptime': { checks: [] },
      '/api/v1/latency-points': { checks: [] },
      '/api/v1/sections': { sections: [] },
      '/api/v1/homepage/spacers': { spacers: [] },
      '/api/v1/session': { authenticated: false, mode: 'standalone' },
    };
    const code = url.pathname === '/api/v1/status' ? status() : url.pathname === '/api/v1/incidents/login' ? detail() : 200;
    await route.fulfill({ status: code, json: responses[url.pathname] ?? {} });
  });
}

test('a slow, failing incident feed does not block status and can be retried independently', async ({ page }, testInfo) => {
  await page.setViewportSize({ width: 390, height: 844 });
  let first = true;
  let finishFirst;
  const pending = new Promise((resolve) => (finishFirst = resolve));
  await mockStatus(page, { list: async (route) => {
    if (first) {
      first = false;
      await pending;
      await route.fulfill({ status: 503, body: 'internal backend information' });
    } else {
      await route.fulfill({ json: { incidents: [incident] } });
    }
  } });
  await page.goto('/');
  try {
    await expect(page.getByRole('button', { name: /^Public API/ })).toBeVisible();
    await expect(page.getByText('Checking for published incidents.')).toBeVisible();
  } finally {
    finishFirst();
  }
  const retry = page.getByRole('button', { name: 'Retry incident feed' });
  await expect(retry).toBeVisible();
  await expect(page.getByText('Published incidents couldn’t be loaded.')).toBeVisible();
  await expect(page.locator('body')).not.toContainText(/\/api\/v1|No incidents recorded|All systems operational/);
  // Monitors look fine but published incidents are unknown: neutral, not green.
  const hero = page.getByRole('region', { name: 'Current service status' });
  await expect(hero).toHaveAttribute('data-health', 'unconfirmed');
  await expect(hero).toContainText('Monitors look normal');
  await expect(hero).toContainText('an ongoing incident can’t be ruled out');
  await page.screenshot({ path: testInfo.outputPath('incident-feed-unavailable-mobile.png') });
  await retry.focus();
  await page.keyboard.press('Enter');
  await expect(page.getByText(incident.updates[0].body)).toBeVisible();
  await expect(retry).toHaveCount(0);
  await expect(hero).not.toHaveAttribute('data-health', 'unconfirmed');
  await expect(page.getByRole('button', { name: /^Public API/ })).toBeVisible();
  await expect(page.getByRole('region', { name: 'Active incident updates' })).toContainText('Monitor name unavailable');
  await expect(page.locator('body')).not.toContainText(hiddenId);
});

test('changing to an unavailable history range retains active incidents, but not previous-range history', async ({ page }) => {
  const earlier = { ...incident, id: 'earlier', title: 'Previous-range incident', state: 'resolved', resolved_at: now - 172_800_000, started_at: now - 172_900_000 };
  await mockStatus(page, { list: (route) => {
    const since = Number(new URL(route.request().url()).searchParams.get('since'));
    return since > now - 2 * 86_400_000
      ? route.fulfill({ status: 503, json: {} })
      : route.fulfill({ json: { incidents: [incident, earlier] } });
  } });
  await page.goto('/');
  await expect(page.getByRole('link', { name: /Previous-range incident/ })).toBeVisible();
  await page.getByRole('button', { name: '24h', exact: true }).click();
  await expect(page.getByText('Showing last known incidents.', { exact: false })).toBeVisible();
  await expect(page.getByText('Incident history for this range is unavailable.')).toBeVisible();
  await expect(page.getByRole('heading', { name: 'Sign-in delays' })).toBeVisible();
  await expect(page.getByRole('link', { name: /Previous-range incident/ })).toHaveCount(0);
});

test('reconnect refreshes status even when known incidents cannot be refreshed', async ({ page }, testInfo) => {
  let failed = false;
  let closeSocket;
  await mockStatus(page, {
    socket: (connection) => (closeSocket = () => connection.close()),
    latency: () => failed ? 87 : 42,
    list: (route) => route.fulfill({ status: failed ? 503 : 200, json: { incidents: [incident] } }),
  });
  await page.goto('/');
  const row = page.getByRole('button', { name: /^Public API/ });
  await expect(row).toContainText('42 ms');
  await expect(page.getByRole('heading', { name: 'Sign-in delays' })).toBeVisible();
  await expect.poll(() => typeof closeSocket).toBe('function');
  failed = true;
  await closeSocket();
  await expect(row).toContainText('87 ms');
  await expect(page.getByText('Showing last known incidents.', { exact: false })).toBeVisible();
  await expect(page.getByRole('heading', { name: 'Sign-in delays' })).toBeVisible();
  await page.screenshot({ path: testInfo.outputPath('incident-feed-unavailable-desktop.png') });
});

test('incident permalink can recover even when service status is unavailable', async ({ page }) => {
  let failed = true;
  await mockStatus(page, { list: (route) => route.fulfill({ json: { incidents: [incident] } }), status: () => 503, detail: () => failed ? 503 : 200 });
  await page.goto('/#/incident/login');
  const retry = page.getByRole('button', { name: 'Retry incident', exact: true });
  await expect(retry).toBeVisible();
  failed = false;
  await retry.click();
  await expect(page.getByRole('heading', { name: 'Sign-in delays' })).toBeVisible();
  await expect(page.getByText('Monitor name unavailable')).toBeVisible();
  await expect(page.locator('body')).not.toContainText(hiddenId);
});

test('a capped incident feed cannot produce an all-clear', async ({ page }) => {
  const resolved = Array.from({ length: 1000 }, (_, i) => ({ ...incident, id: `resolved-${i}`, state: 'resolved', resolved_at: now - 10_000, updates: [] }));
  await mockStatus(page, { list: (route) => route.fulfill({ json: { incidents: resolved } }) });
  await page.goto('/');
  const hero = page.getByRole('region', { name: 'Current service status' });
  await expect(hero).toHaveAttribute('data-health', 'unconfirmed');
  await expect(hero).toContainText('Incident history is incomplete');
  await expect(hero).not.toContainText(/no active incidents|all systems operational/i);
});

test('periodic snapshots keep unchanged healthy checks fresh', async ({ page }) => {
  const start = Date.now();
  let observedAt = start;
  let requests = 0;
  await page.clock.install({ time: start });
  await mockStatus(page, { list: (route) => route.fulfill({ json: { incidents: [] } }) });
  await page.route('**/api/v1/status*', (route) => {
    requests += 1;
    return route.fulfill({ json: {
      checks: [{ check_id: 'api', name: 'Public API', status: 'up', latency_ms: 42, last_check: observedAt, cron: '*/30 * * * * *', uptime_24h: 1 }],
      page: 0, total_checks: 1, has_more: false, agents: [], sections: [], maintenance: [],
    } });
  });
  await page.goto('/');
  const hero = page.getByRole('region', { name: 'Current service status' });
  await expect(hero).toHaveAttribute('data-health', 'operational');
  // No state-change event is sent. The server advances the latest successful
  // probe on each interval, and the page must independently poll it.
  for (let step = 1; step <= 8; step++) {
    observedAt = start + step * 30_000;
    await page.clock.runFor(30_000);
    await expect.poll(() => requests).toBeGreaterThan(step);
  }
  await expect(hero).toHaveAttribute('data-health', 'operational');
  await expect(hero).not.toContainText('Last known');
  await expect(page.getByRole('button', { name: /^Public API/ })).toContainText('Operational');
});

test('page navigation survives polling and WebSocket refresh, and old charts cannot replace the new page', async ({ page }) => {
  const start = Date.now();
  await page.clock.install({ time: start });
  let socket;
  await mockStatus(page, { list: (route) => route.fulfill({ json: { incidents: [] } }), socket: (connection) => { socket = connection; } });
  let releaseNavigation;
  let releaseOldCharts;
  const navigation = new Promise((resolve) => { releaseNavigation = resolve; });
  const oldCharts = new Promise((resolve) => { releaseOldCharts = resolve; });
  let firstPageRequests = 0;
  let nextPageRequests = 0;
  let oldChartRequests = 0;
  let oldChartsCompleted = 0;
  await page.route('**/api/v1/status*', async (route) => {
    const number = Number(new URL(route.request().url()).searchParams.get('page') ?? 0);
    if (number === 1) { nextPageRequests++; await navigation; } else firstPageRequests++;
    await route.fulfill({ json: { checks: [{ check_id: number ? 'page-one' : 'api', name: number ? 'Second page' : 'First page', status: 'up', latency_ms: 42, last_check: start, uptime_24h: 1 }], page: number, total_checks: 101, has_more: number === 0, agents: [], sections: [], maintenance: [] } });
  });
  await page.route('**/api/v1/uptime?*', async (route) => {
    const number = Number(new URL(route.request().url()).searchParams.get('page') ?? 0);
    if (number === 0) { oldChartRequests++; await oldCharts; }
    await route.fulfill({ json: { checks: [{ check_id: 'page-one', overall_uptime: number ? 0.99 : 0.11, buckets: [] }] } });
    if (number === 0) oldChartsCompleted++;
  });
  try {
    await page.goto('/');
    await expect(page.getByRole('button', { name: /^First page/ })).toBeVisible();
    await expect.poll(() => oldChartRequests).toBeGreaterThan(0);
    await expect.poll(() => !!socket).toBe(true);
    await page.getByRole('button', { name: 'Next', exact: true }).click();
    await expect.poll(() => nextPageRequests).toBe(1);
    const before = firstPageRequests;
    socket.send(JSON.stringify({ type: 'state_change', check_id: 'api', from: 'up', to: 'down', timestamp: start }));
    await expect(page.getByRole('button', { name: /^First page/ })).toContainText('Down');
    await page.clock.runFor(30_000);
    expect(firstPageRequests).toBe(before);
    releaseNavigation();
    const row = page.getByRole('button', { name: /^Second page/ });
    await expect(row).toBeVisible();
    await expect(row).toContainText('99');
    releaseOldCharts();
    await expect.poll(() => oldChartsCompleted).toBe(oldChartRequests);
    await expect(row).toContainText('99');
    await expect(page.getByRole('navigation', { name: 'monitor pages' })).toContainText('101–101');
  } finally {
    releaseNavigation();
    releaseOldCharts();
  }
});

test('slow background status requests are not superseded by later polling intervals', async ({ page }) => {
  const start = Date.now();
  await page.clock.install({ time: start });
  await mockStatus(page, { list: (route) => route.fulfill({ json: { incidents: [] } }) });
  let release;
  const slow = new Promise((resolve) => { release = resolve; });
  let requests = 0;
  let block = false;
  await page.route('**/api/v1/status*', async (route) => {
    requests++;
    const isSlow = block;
    if (isSlow) await slow;
    await route.fulfill({ json: { checks: [{ check_id: 'api', name: isSlow ? 'Updated snapshot' : 'Initial snapshot', status: 'up', latency_ms: 42, last_check: start, uptime_24h: 1 }], page: 0, total_checks: 1, has_more: false, agents: [], sections: [], maintenance: [] } });
  });
  try {
    await page.goto('/');
    await expect(page.getByRole('button', { name: /^Initial snapshot/ })).toBeVisible();
    block = true;
    const before = requests;
    await page.clock.runFor(30_000);
    await expect.poll(() => requests).toBe(before + 1);
    await page.clock.runFor(90_000);
    expect(requests).toBe(before + 1);
    release();
    await expect(page.getByRole('button', { name: /^Updated snapshot/ })).toBeVisible();
  } finally {
    release();
  }
});

test('stalled background status times out and a later poll recovers without applying its late response', async ({ page }) => {
  const start = Date.now();
  await page.clock.install({ time: start });
  await mockStatus(page, { list: (route) => route.fulfill({ json: { incidents: [] } }) });
  let release;
  const stalled = new Promise((resolve) => { release = resolve; });
  let requests = 0;
  let stallNext = false;
  let hasStalled = false;
  await page.route('**/api/v1/status*', async (route) => {
    ++requests;
    const held = stallNext && !hasStalled;
    if (held) { hasStalled = true; await stalled; }
    const name = held ? 'Stale snapshot' : hasStalled ? 'Recovered snapshot' : 'Initial snapshot';
    try {
      await route.fulfill({ json: { checks: [{ check_id: 'api', name, status: 'up', latency_ms: 42, last_check: start, uptime_24h: 1 }], page: 0, total_checks: 1, has_more: false, agents: [], sections: [], maintenance: [] } });
    } catch { /* A timed-out request may already have been aborted. */ }
  });
  try {
    await page.goto('/');
    await expect(page.getByRole('button', { name: /^Initial snapshot/ })).toBeVisible();
    stallNext = true;
    const before = requests;
    await page.clock.runFor(30_000);
    await expect.poll(() => requests).toBe(before + 1);
    await page.clock.runFor(150_000);
    await expect(page.getByRole('button', { name: /^Recovered snapshot/ })).toBeVisible();
    release();
    await expect(page.getByRole('button', { name: /^Stale snapshot/ })).toHaveCount(0);
    await expect(page.getByRole('button', { name: /^Recovered snapshot/ })).toBeVisible();
  } finally { release(); }
});

test('stalled navigation times out and a retry can reach the requested page', async ({ page }) => {
  const start = Date.now();
  await page.clock.install({ time: start });
  await mockStatus(page, { list: (route) => route.fulfill({ json: { incidents: [] } }) });
  let release;
  const stalled = new Promise((resolve) => { release = resolve; });
  let navigations = 0;
  await page.route('**/api/v1/status*', async (route) => {
    const number = Number(new URL(route.request().url()).searchParams.get('page') ?? 0);
    const current = number ? ++navigations : 0;
    if (current === 1) await stalled;
    const name = number ? current === 1 ? 'Stale page' : 'Recovered page' : 'Initial page';
    try {
      await route.fulfill({ json: { checks: [{ check_id: number ? 'next' : 'first', name, status: 'up', latency_ms: 42, last_check: start, uptime_24h: 1 }], page: number, total_checks: 101, has_more: number === 0, agents: [], sections: [], maintenance: [] } });
    } catch { /* The browser may have cancelled the timed-out request. */ }
  });
  try {
    await page.goto('/');
    await expect(page.getByRole('button', { name: /^Initial page/ })).toBeVisible();
    await page.getByRole('button', { name: 'Next', exact: true }).click();
    await expect.poll(() => navigations).toBe(1);
    await page.clock.runFor(120_000);
    await page.getByRole('button', { name: 'Next', exact: true }).click();
    await expect(page.getByRole('button', { name: /^Recovered page/ })).toBeVisible();
    release();
    await expect(page.getByRole('button', { name: /^Stale page/ })).toHaveCount(0);
  } finally { release(); }
});

test('a background response started before navigation cannot restore the old page', async ({ page }) => {
  const start = Date.now();
  await page.clock.install({ time: start });
  await mockStatus(page, { list: (route) => route.fulfill({ json: { incidents: [] } }) });
  let release;
  const slow = new Promise((resolve) => { release = resolve; });
  let holdBackground = false;
  let backgroundRequests = 0;
  let completed = false;
  await page.route('**/api/v1/status*', async (route) => {
    const number = Number(new URL(route.request().url()).searchParams.get('page') ?? 0);
    const held = number === 0 && holdBackground;
    if (held) { backgroundRequests++; await slow; }
    await route.fulfill({ json: { checks: [{ check_id: number ? 'next' : 'first', name: number ? 'New page' : 'Old page', status: 'up', latency_ms: 42, last_check: start, uptime_24h: 1 }], page: number, total_checks: 101, has_more: number === 0, agents: [], sections: [], maintenance: [] } });
    if (held) completed = true;
  });
  try {
    await page.goto('/');
    await expect(page.getByRole('button', { name: /^Old page/ })).toBeVisible();
    holdBackground = true;
    await page.clock.runFor(30_000);
    await expect.poll(() => backgroundRequests).toBe(1);
    await page.getByRole('button', { name: 'Next', exact: true }).click();
    await expect(page.getByRole('button', { name: /^New page/ })).toBeVisible();
    release();
    await expect.poll(() => completed).toBe(true);
    await expect(page.getByRole('button', { name: /^New page/ })).toBeVisible();
    await expect(page.getByRole('navigation', { name: 'monitor pages' })).toContainText('101–101');
  } finally {
    release();
  }
});

test('a monitor that has stopped reporting shows when it was last checked, not a live status', async ({ page }, testInfo) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await mockStatus(page, { list: (route) => route.fulfill({ json: { incidents: [] } }) });
  await page.route('**/api/v1/status*', (route) => route.fulfill({ json: {
    checks: [
      { check_id: 'api', name: 'Public API', status: 'up', latency_ms: 42, last_check: Date.now() - 10_000, cron: '*/30 * * * * *', uptime_24h: 1 },
      { check_id: 'mail', name: 'Mail relay', status: 'up', latency_ms: 30, last_check: Date.now() - 150 * 60_000, cron: '*/30 * * * * *', uptime_24h: 1 },
    ],
    page: 0, total_checks: 2, has_more: false, agents: [], sections: [], maintenance: [],
  } }));
  await page.goto('/');
  const mail = page.getByRole('button', { name: /^Mail relay/ });
  await expect(mail).toContainText('Last checked 2h ago');
  await expect(mail).not.toContainText('Operational');
  await expect(page.getByRole('button', { name: /^Public API/ })).toContainText('Operational');
  // One quiet monitor: the verdict holds but says so.
  await expect(page.locator('.public-status-hero')).toHaveAttribute('data-health', 'operational');
  await expect(page.locator('.public-status-hero')).toContainText('1 monitor hasn’t reported on schedule');
  await page.screenshot({ path: testInfo.outputPath('stale-monitor-mobile.png') });
});

test('when every monitor has gone quiet the hero claims only last-known health', async ({ page }, testInfo) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await mockStatus(page, { list: (route) => route.fulfill({ json: { incidents: [] } }) });
  await page.route('**/api/v1/status*', (route) => route.fulfill({ json: {
    checks: [
      { check_id: 'api', name: 'Public API', status: 'up', latency_ms: 42, last_check: Date.now() - 2 * 3_600_000, cron: '*/30 * * * * *', uptime_24h: 1, group: 'Core' },
      // Daily at 03:00 UTC, last seen five days ago: three runs missed.
      { check_id: 'backup', name: 'Nightly backup', status: 'up', latency_ms: 30, last_check: Date.now() - 5 * 86_400_000 - 3_600_000, cron: '0 0 3 * * *', uptime_24h: 1, group: 'Core' },
    ],
    page: 0, total_checks: 2, has_more: false, agents: [], maintenance: [],
    // The rollup is built from these same two monitors, so it adds no evidence.
    sections: [{ name: 'Core', checks: 2, degraded: 0, down: 0, paused: 0, status: 'up' }],
  } }));
  await page.route('**/api/v1/sections', (route) => route.fulfill({ json: { sections: [{ name: 'Core', position: 0, collapsed: false, display: 'inline' }] } }));
  await page.goto('/');
  const group = page.getByRole('button', { name: /^Core/ });
  await expect(group).toContainText('Not reporting');
  await expect(group).not.toContainText('Operational');
  const hero = page.locator('.public-status-hero');
  await expect(hero).toHaveAttribute('data-health', 'stale');
  await expect(hero.getByRole('heading', { level: 1 })).toHaveText('Last known: operational');
  await expect(hero).not.toContainText('All systems operational');
  await expect(page.getByRole('button', { name: /^Nightly backup/ })).toContainText('Last checked 5d ago');
  await page.screenshot({ path: testInfo.outputPath('all-quiet-mobile.png') });
});
