// Run after make web. All requests stay inside the Playwright fixture.
const {test} = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const {chromium} = require('playwright');

test('embedded login, resource sorting, terminal completion and sign-out', {timeout: 25000}, async t => {
    const browser = await chromium.launch({executablePath: process.env.CHROMIUM_PATH});
    t.after(() => browser.close());
    const page = await browser.newPage({viewport: {width: 1280, height: 800}});
    page.setDefaultTimeout(12000);
    const errors = [];
    page.on('pageerror', e => errors.push(e.message));
    const guests = ['sb-unknown', 'sb-zero', 'sb-most'].map((sandboxID, i) => ({
        sandboxID, state: 'running', templateID: 'base',
        metrics: i ? {reclaimableBytes: (i - 1) * 1048576} : {}
    }));
    await page.route('**/*', route => {
        const request = route.request();
        const url = new URL(request.url());
        if (url.pathname === '/dashboard/session' || url.pathname === '/dashboard/rpc') {
            if (request.headers()['x-api-key'] !== 'fixture') return route.fulfill({status: 401});
            if (url.pathname.endsWith('/session')) return route.fulfill({status: 204});
            const rows = request.postDataJSON().List === 'Sandboxes' ? guests : [];
            return route.fulfill({json: {Ok: {rows, endpoint: 'demo', notice: ''}}});
        }
        const file = url.pathname === '/dashboard/' ? 'index.html' : path.basename(url.pathname);
        return route.fulfill({path: path.join(__dirname, '../dist', file)});
    });
    // Capture actual terminal frames after the GPUI root has dispatched shortcuts.
    const keys = [];
    const ready = Promise.withResolvers();
    const typed = Promise.withResolvers();
    await page.routeWebSocket('**/dashboard/rpc', ws => {
        ws.onMessage(data => {
            if (typeof data === 'string') {
                if (data.includes('Terminal')) {
                    ws.send(Buffer.from('\x1b[?2004h$ '));
                    ready.resolve(JSON.parse(data)[1].Terminal);
                }
                return;
            }
            keys.push(data);
            if (data.toString() === 'z') typed.resolve();
        });
    });
    const stored = () => page.evaluate(() => localStorage.getItem('aenv.dashboard.api-key'));
    const url = 'http://dashboard.test/dashboard/';
    await page.goto(url);
    const input = page.locator('input[type=password]');
    await input.fill('bad');
    await page.check('#remember');
    await input.press('Enter');
    await page.getByText(/key rejected/).waitFor();
    assert.equal(await stored(), null);
    await input.fill('fixture');
    await input.press('Enter');
    await page.waitForSelector('canvas');
    assert.equal(page.url(), url);
    assert.equal(await stored(), 'fixture');
    const inventory = page.waitForResponse(r => r.url().endsWith('/rpc') &&
        r.request().postDataJSON().List === 'Sandboxes');
    await page.reload();
    await inventory;
    const click = async (x, y) => {
        await page.mouse.move(x, y);
        await page.waitForFunction(() => {
            const canvas = document.querySelector('canvas');
            return canvas && getComputedStyle(canvas).cursor === 'pointer';
        });
        await page.mouse.click(x, y);
    };
    await click(1030, 310); // Reclaimable
    const history = page.waitForRequest(r => r.url().endsWith('/rpc') && r.postDataJSON().History);
    await click(735, 355);
    assert.equal((await history).postDataJSON().History, 'sb-most');
    await page.keyboard.press('Escape');
    await click(1160, 355); // Shell for the first sorted row
    assert.equal(await ready.promise, 'sb-most');
    await page.keyboard.type('ec');
    await page.keyboard.press('Tab');
    await page.keyboard.press('Shift+Tab');
    await page.keyboard.type('z');
    await typed.promise;
    assert.equal(Buffer.concat(keys).toString(), 'ec\t\x1b[Zz');
    await click(1225, 22); // Dock
    await click(1220, 25);
    await input.waitFor({state: 'visible'});
    assert.equal(await stored(), null);
    assert.deepEqual(errors, []);
});
