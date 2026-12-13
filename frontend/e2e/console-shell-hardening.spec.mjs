import { expect, test } from '@playwright/test';

test.use({ launchOptions: { args: ['--no-sandbox'], ignoreDefaultArgs: ['--hide-scrollbars'] } });
const identity = (id = 'lighthouse-local') => ({ self: { node_id: id } });
const json = (route, body, status = 200) => route.fulfill({ status, contentType: 'application/json', body: JSON.stringify(body) });

async function openConsole(page, handleCluster = (route) => json(route, identity()), connected = true) {
  await page.routeWebSocket('**/api/v1/ws', (socket) => { if (!connected) socket.close(); });
  await page.route('**/api/v1/**', async (route) => {
    const path = new URL(route.request().url()).pathname;
    if (path === '/api/v1/cluster') return handleCluster(route);
    const body = {
      '/api/v1/session': { authenticated: true, mode: 'coordinator' },
      '/api/v1/admin/checks': { checks: [], has_more: false },
      '/api/v1/admin/notifiers': { notifiers: [], unrouted_checks: [], undelivered: [] },
      '/api/v1/logout': {},
      '/api/v1/status': { checks: [], page: 0, limit: 100, total_checks: 0, has_more: false, agents: [], maintenance: [], sections: [] },
      '/api/v1/sections': { sections: [] },
      '/api/v1/homepage/spacers': { spacers: [] },
      '/api/v1/incidents': { incidents: [], groups: [] },
      '/api/v1/alerts': { alerts: [] },
      '/api/v1/uptime': { days: 30, checks: [] },
      '/api/v1/latency-points': { checks: [] },
    }[path];
    return json(route, body ?? { error: 'Fixture unavailable' }, body ? 200 : 501);
  });
  await page.goto('/#/admin/checks');
  await expect(page.getByRole('heading', { name: 'Checks', exact: true })).toBeVisible();
}

async function visibleIdentity(page, width) {
  if (width < 768) {
    await page.getByRole('button', { name: 'Open navigation' }).click();
    return page.locator('.drawer-identity');
  }
  return page.locator('.nav-footer');
}

async function noOverflow(page) {
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= document.documentElement.clientWidth)).toBe(true);
}

for (const size of [
  { name: 'short-desktop', width: 1280, height: 600 },
  { name: 'mobile', width: 390, height: 844 },
  { name: 'narrow', width: 320, height: 568 },
  { name: 'zoom-layout', width: 720, height: 450 },
]) {
  test(`${size.name}: first Tab offers a route-safe keyboard bypass`, async ({ page }, testInfo) => {
    await page.setViewportSize(size);
    await openConsole(page);
    const skip = page.getByRole('link', { name: 'Skip to main content' });
    await page.keyboard.press('Tab');
    await expect(skip).toBeFocused();
    await expect(skip).toBeInViewport();
    await page.screenshot({ path: testInfo.outputPath(`${size.name}-skip-link.png`) });
    await page.keyboard.press('Enter');
    await expect(page.getByRole('main')).toBeFocused();
    await expect(page).toHaveURL(/#\/admin\/checks$/);
    await page.keyboard.press('Tab');
    await expect(page.getByRole('button', { name: 'New check', exact: true })).toBeFocused();
    await noOverflow(page);
  });

  test(`${size.name}: an identity failure is visible and retry recovers without leaving the panel`, async ({ page }, testInfo) => {
    await page.setViewportSize(size);
    let requests = 0;
    let release;
    const pending = new Promise((resolve) => { release = resolve; });
    await openConsole(page, async (route) => {
      if (++requests === 1) return json(route, { error: 'Backend unavailable' }, 503);
      await pending;
      return json(route, identity());
    });
    try {
      const footer = await visibleIdentity(page, size.width);
      await expect(footer).toContainText('Node identity unavailable.');
      await expect(footer).toContainText('Coordinator');
      const retry = footer.getByRole('button', { name: 'Retry node lookup' });
      await expect(retry).toBeInViewport();
      await noOverflow(page);
      await page.screenshot({ path: testInfo.outputPath(`${size.name}-identity-error.png`) });
      // Several events in one render turn must not create overlapping requests.
      await retry.evaluate((button) => { button.click(); button.click(); button.click(); });
      await expect(footer).toContainText('Loading node identity…');
      await expect(retry).not.toBeVisible();
      expect(requests).toBe(2);
      release();
      await expect(footer.locator('.node-id')).toHaveText('lighthouse-local');
      expect(requests).toBe(2);
      await expect(page).toHaveURL(/#\/admin\/checks$/);
      await expect(page.locator('.topbar')).not.toContainText('lighthouse-local');
      await page.screenshot({ path: testInfo.outputPath(`${size.name}-identity-recovered.png`) });
    } finally {
      release();
    }
  });

  test(`${size.name}: long mixed-script identity does not push controls out of view`, async ({ page }, testInfo) => {
    await page.setViewportSize(size);
    const longId = 'regional-東京-سرویس‌پایش-🌊-' + 'abcdefghij'.repeat(15);
    await openConsole(page, (route) => json(route, identity(longId)));
    const footer = await visibleIdentity(page, size.width);
    await expect(footer.locator('.node-id')).toHaveText(longId);
    await expect(footer.locator('.node-id')).toHaveAttribute('title', longId);
    expect(await footer.locator('.node-id').evaluate((element) => getComputedStyle(element).unicodeBidi)).toBe('isolate');
    await expect(footer).toBeInViewport();
    await noOverflow(page);
    if (size.width < 768) await expect(page.getByRole('button', { name: 'Close navigation' })).toBeInViewport();
    else await expect(footer.getByRole('button', { name: 'Log out' })).toBeInViewport();
    await page.screenshot({ path: testInfo.outputPath(`${size.name}-long-identity.png`) });
  });
}

for (const failure of [
  { name: 'network failure', handle: (route) => route.abort('internetdisconnected'), copy: 'Node identity unavailable.' },
  { name: 'permission denied', handle: (route) => json(route, { error: 'Forbidden' }, 403), copy: 'Node identity access denied.' },
  { name: 'rate limited', handle: (route) => json(route, { error: 'Too many requests' }, 429), copy: 'Node identity unavailable.' },
  { name: 'invalid JSON', handle: (route) => route.fulfill({ contentType: 'application/json', body: '{bad' }), copy: 'Node identity unavailable.' },
  { name: 'missing identity', handle: (route) => json(route, {}), copy: 'Node identity unavailable.' },
]) {
  test(`${failure.name} leaves the console usable`, async ({ page }) => {
    await openConsole(page, failure.handle);
    await expect(page.locator('.nav-footer')).toContainText(failure.copy);
    await expect(page.getByRole('button', { name: 'Retry node lookup' })).toBeVisible();
    await expect(page.getByRole('button', { name: 'New check', exact: true })).toBeEnabled();
    await expect(page).toHaveURL(/#\/admin\/checks$/);
  });
}

test('closing the mobile drawer normally restores focus to its trigger', async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await openConsole(page);
  const trigger = page.getByRole('button', { name: 'Open navigation' });
  await trigger.click();
  await page.getByRole('button', { name: 'Close navigation' }).click();
  await expect(trigger).toBeFocused();
});

for (const width of [1440, 390]) {
  test(`${width}px: an expired session offers the existing sign-in flow instead of retrying credentials forever`, async ({ page }) => {
    await page.setViewportSize({ width, height: 844 });
    await openConsole(page, (route) => json(route, { error: 'Unauthorized' }, 401));
    const footer = await visibleIdentity(page, width);
    await expect(footer).toContainText('Session expired.');
    await footer.getByRole('button', { name: 'Sign in again' }).click();
    const login = page.getByRole('dialog').filter({ has: page.getByRole('heading', { name: 'Admin sign in' }) });
    await expect(login).toBeVisible();
    await expect(login.getByRole('textbox', { name: 'Password' })).toBeFocused();
    await expect(page).toHaveURL(/#\/admin\/checks$/);
  });
}

test('a stalled lookup times out and allows a fresh request', async ({ page }) => {
  await page.clock.install();
  let release;
  const pending = new Promise((resolve) => { release = resolve; });
  let requests = 0;
  await openConsole(page, async (route) => {
    if (++requests === 1) await pending;
    await json(route, identity()).catch(() => {});
  });
  try {
    await expect(page.locator('.nav-footer')).toContainText('Loading node identity…');
    await page.clock.fastForward(10_001);
    await expect(page.locator('.nav-footer')).toContainText('Node identity timed out.');
    await page.getByRole('button', { name: 'Retry node lookup' }).click();
    await expect(page.locator('.nav-footer .node-id')).toHaveText('lighthouse-local');
    expect(requests).toBe(2);
  } finally {
    release();
  }
});

for (const width of [1440, 1024, 390, 320]) {
  test(`${width}px: polished controls preserve navigation, focus and sign-out`, async ({ page }, testInfo) => {
    const errors = [];
    page.on('pageerror', (error) => errors.push(error.message));
    await page.setViewportSize({ width, height: 844 });
    await openConsole(page, undefined, false);
    const mobile = width < 768;
    const context = page.locator('.crumb .context');
    const slash = page.locator('.crumb .slash');
    if (mobile) {
      await expect(context).not.toBeVisible();
      await expect(slash).not.toBeVisible();
      expect(await page.locator('.crumb').innerText()).not.toContain('Workspace');
    } else {
      await expect(context).toBeVisible();
      await expect(slash).toBeVisible();
    }
    await expect(slash).toHaveAttribute('aria-hidden', 'true');
    if (mobile) {
      await page.getByRole('button', { name: 'Open navigation' }).click();
      const close = page.getByRole('button', { name: 'Close navigation' });
      await expect(close.locator('svg')).toHaveAttribute('aria-hidden', 'true');
      await close.click();
      await expect(page.getByRole('button', { name: 'Open navigation' })).toBeFocused();
      await page.getByRole('button', { name: 'Open navigation' }).click();
    }
    const nav = page.getByRole('navigation', { name: mobile ? 'Mobile main' : 'Main', exact: true });
    const selected = nav.getByRole('button', { name: 'Checks', exact: true });
    const selectedColor = await selected.evaluate((element) => getComputedStyle(element).backgroundColor);
    await selected.hover();
    await expect.poll(() => selected.evaluate((element) => getComputedStyle(element).backgroundColor)).toBe(selectedColor);
    await nav.getByRole('button', { name: 'Notifications', exact: true }).click();
    await expect(page.locator('.crumb strong')).toHaveText('Notifications');
    await expect(page.locator('.header-live')).toHaveText('Disconnected');
    const title = await page.locator('.crumb strong').boundingBox();
    const live = await page.locator('.header-live').boundingBox();
    expect(title.x + title.width).toBeLessThanOrEqual(live.x);
    await noOverflow(page);
    await page.screenshot({ path: testInfo.outputPath(`polished-${width}px-header.png`) });
    if (mobile) await page.getByRole('button', { name: 'Open navigation' }).click();
    const logout = page.getByRole('button', { name: 'Log out', exact: true });
    await expect(logout.locator('svg')).toHaveAttribute('aria-hidden', 'true');
    const target = await logout.boundingBox();
    expect(target.width).toBeGreaterThanOrEqual(44);
    expect(target.height).toBeGreaterThanOrEqual(44);
    await logout.focus();
    await page.keyboard.press('Shift+Tab');
    await page.keyboard.press('Tab');
    await expect(logout).toBeFocused();
    await expect(logout).toHaveCSS('outline-style', 'solid');
    await page.screenshot({ path: testInfo.outputPath(`polished-${width}px-logout-focus.png`) });
    const request = page.waitForRequest((request) => request.url().endsWith('/api/v1/logout') && request.method() === 'POST');
    await page.keyboard.press('Enter');
    await request;
    await expect(page.locator('.console')).toHaveCount(0);
    expect(errors).toEqual([]);
  });
}
