import { expect, test } from '@playwright/test';

// Chromium normally hides scrollbars in screenshots. Exercise the painted rail.
test.use({ launchOptions: { args: ['--no-sandbox'], ignoreDefaultArgs: ['--hide-scrollbars'] } });

async function mockConsole(page) {
  await page.routeWebSocket('**/api/v1/ws', () => {});
  await page.route('**/api/v1/**', async (route) => {
    const payload = {
      '/api/v1/session': { authenticated: true, mode: 'coordinator' },
      '/api/v1/cluster': { self: { node_id: 'lighthouse-local' } },
      '/api/v1/admin/checks': { checks: [], has_more: false },
      '/api/v1/status': { checks: [], page: 0, limit: 100, total_checks: 0, has_more: false, agents: [], maintenance: [], sections: [] },
      '/api/v1/sections': { sections: [] },
      '/api/v1/homepage/spacers': { spacers: [] },
      '/api/v1/incidents': { incidents: [{ id: 'one', title: 'API outage', state: 'detected', acknowledged: false, started_at: Date.now(), resolved_at: null, duration_ms: 0, global: false, origin_check: null, checks: [] }], groups: [] },
      '/api/v1/alerts': { alerts: [] },
      '/api/v1/uptime': { days: 30, checks: [] },
      '/api/v1/latency-points': { checks: [] },
    }[new URL(route.request().url()).pathname];
    await route.fulfill({ status: payload ? 200 : 501, contentType: 'application/json', body: JSON.stringify(payload ?? { error: 'Fixture unavailable' }) });
  });
  await page.goto('/#/admin/checks');
  await expect(page.locator('.nav-footer .mono-text')).toHaveText('lighthouse-local');
}

for (const size of [
  { name: 'short-desktop', width: 1280, height: 600, overflow: true },
  { name: 'tall-desktop', width: 1440, height: 1000, overflow: false },
  { name: 'tablet-landscape', width: 1024, height: 600, overflow: true },
  { name: 'tablet-portrait', width: 768, height: 1024, overflow: false },
  { name: 'mobile-portrait', width: 390, height: 844, overflow: true },
  { name: 'mobile-landscape', width: 740, height: 390, overflow: true },
  { name: 'narrow-mobile', width: 320, height: 568, overflow: true },
]) {
  test(`${size.name}: navigation reveals overflow and keeps exits reachable`, async ({ page }, testInfo) => {
    await page.setViewportSize({ width: size.width, height: size.height });
    await mockConsole(page);
    const mobile = size.width < 768;
    if (mobile) await page.getByRole('button', { name: 'Open navigation' }).click();
    const nav = page.getByRole('navigation', { name: mobile ? 'Mobile main' : 'Main', exact: true });
    const anchor = mobile ? page.locator('.dialog-head') : page.locator('.nav-footer');
    const originalAnchor = await anchor.boundingBox();
    const styles = await nav.evaluate((element) => {
      const css = getComputedStyle(element);
      return {
        overflow: element.scrollHeight > element.clientHeight,
        gutter: css.scrollbarGutter,
        padding: parseFloat(css.paddingRight),
        railWidth: parseFloat(getComputedStyle(element, '::-webkit-scrollbar').width),
        track: getComputedStyle(element, '::-webkit-scrollbar-track').backgroundColor,
        thumb: getComputedStyle(element, '::-webkit-scrollbar-thumb').backgroundColor,
      };
    });
    expect(styles.overflow).toBe(size.overflow);
    expect(styles.gutter).toBe('stable');
    expect(styles.padding).toBeGreaterThanOrEqual(5);
    expect(styles.railWidth).toBe(10);
    expect(styles.track).not.toBe(styles.thumb);
    expect(styles.track).not.toBe('rgba(0, 0, 0, 0)');
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= document.documentElement.clientWidth)).toBe(true);
    await page.screenshot({ path: testInfo.outputPath(`${size.name}-top.png`) });

    if (size.overflow) {
      await nav.hover();
      await page.mouse.wheel(0, 900);
      await expect.poll(() => nav.evaluate((element) => element.scrollTop)).toBeGreaterThan(0);
      expect(await anchor.boundingBox()).toEqual(originalAnchor);
      // At the lower end, the final destination and the fixed exit remain visible.
      const last = nav.getByRole('button', { name: mobile ? 'Log out' : 'Data cleanup', exact: true });
      await expect(last).toBeInViewport();
      await page.screenshot({ path: testInfo.outputPath(`${size.name}-bottom.png`) });
      // Real keyboard focus must scroll destinations back into view in either direction.
      await nav.getByRole('button', { name: 'Overview', exact: true }).focus();
      await expect.poll(() => nav.evaluate((element) => element.scrollTop)).toBeLessThan(10);
      const dataCleanup = nav.getByRole('button', { name: 'Data cleanup', exact: true });
      await dataCleanup.focus();
      await expect(dataCleanup).toBeInViewport();
      await expect(dataCleanup).toBeFocused();
      const focusFits = await dataCleanup.evaluate((element) => {
        const target = element.getBoundingClientRect();
        const rail = element.closest('nav').getBoundingClientRect();
        return target.left - 5 >= rail.left && target.right + 5 <= rail.right;
      });
      expect(focusFits).toBe(true);
    }
    if (mobile) {
      await expect(page.getByRole('button', { name: 'Close navigation' })).toBeInViewport();
      await page.keyboard.press('Escape');
      await expect(page.getByRole('dialog')).not.toBeVisible();
      await expect(page.getByRole('button', { name: 'Open navigation' })).toBeFocused();
    } else {
      await expect(page.locator('.nav-footer').getByRole('button', { name: 'Public status page' })).toBeInViewport();
      await expect(page.locator('.nav-footer').getByRole('button', { name: 'Log out' })).toBeInViewport();
    }
  });
}

test.describe('touch scrolling', () => {
  test.use({ viewport: { width: 740, height: 390 }, isMobile: true, hasTouch: true });
  test('a landscape drawer swipe scrolls navigation without activating a destination', async ({ page }, testInfo) => {
    await mockConsole(page);
    await page.getByRole('button', { name: 'Open navigation' }).tap();
    const nav = page.getByRole('navigation', { name: 'Mobile main', exact: true });
    const bounds = await nav.boundingBox();
    const cdp = await page.context().newCDPSession(page);
    const x = bounds.x + bounds.width / 2;
    const y = bounds.y + bounds.height - 25;
    // Chromium consumes taps that stop an active fling; wait for the gesture's
    // scrollend before testing the close button as a separate interaction.
    const scrollEnded = nav.evaluate((element) => new Promise((resolve) => {
      element.addEventListener('scrollend', () => resolve(true), { once: true });
    }));
    try {
      await cdp.send('Input.dispatchTouchEvent', { type: 'touchStart', touchPoints: [{ x, y }] });
      for (let step = 1; step <= 8; step++) {
        await cdp.send('Input.dispatchTouchEvent', { type: 'touchMove', touchPoints: [{ x, y: y - step * 25 }] });
        await page.evaluate(() => new Promise(requestAnimationFrame));
      }
      await cdp.send('Input.dispatchTouchEvent', { type: 'touchEnd', touchPoints: [] });
      await scrollEnded;
      await expect.poll(() => nav.evaluate((element) => element.scrollTop)).toBeGreaterThan(50);
      await expect(page).toHaveURL(/#\/admin\/checks$/);
      await expect(page.getByRole('button', { name: 'Close navigation' })).toBeInViewport();
      await page.screenshot({ path: testInfo.outputPath('landscape-after-touch-swipe.png') });
      await page.getByRole('button', { name: 'Close navigation' }).tap();
      await expect(page.getByRole('dialog')).not.toBeVisible();
    } finally {
      await cdp.detach();
    }
  });
});
