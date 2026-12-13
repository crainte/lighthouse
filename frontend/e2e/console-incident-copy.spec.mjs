import { expect, test } from '@playwright/test';

const incident = (id, state, acknowledged) => ({
  id, title: `Incident ${id}`, state, acknowledged,
  started_at: Date.now() - 60_000,
  resolved_at: state === 'resolved' ? Date.now() : null,
  duration_ms: 60_000, global: false, origin_check: null, checks: [],
});

async function mockAdmin(page, incidents) {
  await page.routeWebSocket('**/api/v1/ws', (ws) => ws.close());
  await page.route('**/api/v1/**', async (route) => {
    const path = new URL(route.request().url()).pathname;
    const payload = {
      '/api/v1/session': { authenticated: true, mode: 'coordinator' },
      '/api/v1/cluster': { self: { node_id: 'lighthouse-local' } },
      '/api/v1/admin/checks': { checks: [], has_more: false },
      '/api/v1/status': { checks: [], page: 0, limit: 100, total_checks: 0, has_more: false, agents: [], maintenance: [], sections: [] },
      '/api/v1/sections': { sections: [] },
      '/api/v1/homepage/spacers': { spacers: [] },
      '/api/v1/incidents': { incidents, groups: [] },
      '/api/v1/alerts': { alerts: [] },
      '/api/v1/uptime': { days: 30, checks: [] },
      '/api/v1/latency-points': { checks: [] },
    }[path];
    await route.fulfill({ status: payload ? 200 : 501, contentType: 'application/json', body: JSON.stringify(payload ?? { error: `Unhandled mock route: ${path}` }) });
  });
}

const cases = [
  { name: 'no open incidents', incidents: [incident('resolved', 'resolved', false)], label: 'Incidents' },
  { name: 'one unacknowledged incident', incidents: [incident('detected', 'detected', false)], label: 'Incidents At least 1 open At least 1 unacknowledged' },
  { name: 'mixed acknowledgement', incidents: [incident('automatic', 'detected', false), incident('manual', 'detected', true), incident('human', 'investigating', true), incident('resolved', 'resolved', false)], label: 'Incidents At least 3 open At least 1 unacknowledged' },
  { name: 'acknowledged detected incident', incidents: [incident('manual', 'detected', true)], label: 'Incidents At least 1 open' },
  // The API's default page can omit an older open, unacknowledged incident.
  { name: 'bounded recent page', incidents: [...Array.from({ length: 50 }, (_, i) => incident(`recent-${i}`, 'detected', true)), incident('older-hidden', 'detected', false)].slice(0, 50), label: 'Incidents At least 50 open' },
];

for (const size of [
  { name: 'desktop', width: 1440, height: 900 },
  { name: 'mobile', width: 390, height: 844 },
  { name: 'narrow', width: 320, height: 700 },
  // Half the desktop CSS viewport approximates layout at browser 200% zoom;
  // actual browser zoom and assistive-technology output remain manual checks.
  { name: 'zoom-layout', width: 720, height: 450 },
]) {
  test.describe(size.name, () => {
    test.use({ viewport: { width: size.width, height: size.height } });
    for (const state of cases) {
      test(state.name, async ({ page }, testInfo) => {
        await mockAdmin(page, state.incidents);
        await page.goto('/#/admin/checks');
        await expect(page.locator('.nav-footer .mono-text')).toHaveText('lighthouse-local');
        const mobile = size.width < 768;
        if (mobile) await page.getByRole('button', { name: 'Open navigation' }).click();
        const nav = page.getByRole('navigation', { name: mobile ? 'Mobile main' : 'Main', exact: true });
        const button = nav.getByRole('button', { name: state.label, exact: true });
        await expect(button).toBeVisible();
        await expect(button).not.toContainText('All acknowledged');
        const bounds = await button.evaluate((element) => {
          const label = element.querySelector('.nav-label');
          return { width: label.clientWidth, scrollWidth: label.scrollWidth };
        });
        expect(bounds.scrollWidth).toBeLessThanOrEqual(bounds.width);
        expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBe(size.width);
        if (state.name === 'no open incidents') await expect(button.locator('.count-badge')).toHaveCount(0);
        await page.screenshot({ path: testInfo.outputPath(`${size.name}-${state.name.replaceAll(' ', '-')}.png`) });
        await button.click();
        await expect(page).toHaveURL(/#\/admin\/incidents$/);
        if (mobile) await expect(page.getByRole('dialog')).not.toBeVisible();
      });
    }
  });
}
