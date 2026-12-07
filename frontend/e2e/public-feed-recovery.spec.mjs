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
