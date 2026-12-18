// Run after "make web" with Playwright and Chromium installed.
// Intercept all requests so no dashboard server or AENV credentials are needed.
const {test} = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const {chromium} = require('playwright');

test('remote HTTP copy keeps GPUI responsive', async t => {
    const browser = await chromium.launch({executablePath: process.env.CHROMIUM_PATH});
    t.after(() => browser.close());
    const page = await browser.newPage({viewport: {width: 1280, height: 800}});
    page.setDefaultTimeout(8000);
    const errors = [];
    page.on('pageerror', error => errors.push(error.message));
    const sandboxID = 'sb-copy-test';
    await page.route('**/*', route => {
        const url = new URL(route.request().url());
        if (url.pathname === '/dashboard/session') return route.fulfill({status: 204});
        if (url.pathname === '/dashboard/rpc') {
            return route.fulfill({json: {Ok: {
                rows: [{sandboxID, templateID: 'base', state: 'running'}],
                endpoint: 'fixture', notice: ''
            }}});
        }
        const file = url.pathname === '/dashboard/' ? 'index.html' : path.basename(url.pathname);
        return route.fulfill({path: path.join(__dirname, '../dist', file)});
    });

    // Use a non-loopback origin. Localhost has a Clipboard API even over HTTP.
    await page.addInitScript(() => {
        window.copies = [];
        window.addEventListener('copy', event => window.copies.push(event.clipboardData.getData('text/plain')));
    });
    const inventory = page.waitForResponse('**/rpc');
    await page.addInitScript(() => localStorage.setItem('aenv.dashboard.api-key', 'fixture'));
    await page.goto('http://dashboard.test/dashboard/');
    await inventory;
    assert.equal(await page.evaluate(() => isSecureContext), false);

    // GPUI paints the inventory into a canvas. Wait for the ID's pointer cursor.
    await page.mouse.move(342, 365);
    await page.waitForFunction(() => getComputedStyle(document.querySelector('canvas')).cursor === 'pointer');
    await page.mouse.click(342, 365);
    await page.waitForFunction(() => window.copies.length > 0);
    assert.deepEqual(await page.evaluate(() => window.copies), [sandboxID]);

    // Force the manual path for the next write from GPUI's search field.
    await page.evaluate(() => { document.execCommand = () => false; });
    await page.keyboard.press('/');
    await page.keyboard.type('base', {delay: 50});
    await page.keyboard.press('Control+a');
    await page.keyboard.press('Control+c');
    const field = page.locator('dialog input');
    assert.equal(await field.inputValue(), 'base');
    await page.getByRole('button', {name: 'Close'}).click();

    // A new request proves the WASM app can still dispatch clicks.
    const next = page.waitForRequest(req => req.url().endsWith('/rpc') &&
        req.postDataJSON().List === 'Templates');
    await page.mouse.click(85, 184);
    await next;
    assert.deepEqual(errors, []);
});

test('rejected native writes offer manual copy', async t => {
    const browser = await chromium.launch({executablePath: process.env.CHROMIUM_PATH});
    t.after(() => browser.close());
    const page = await browser.newPage();
    await page.route('http://localhost/', route =>
        route.fulfill({path: path.join(__dirname, '../dist/index.html')}));
    await page.addInitScript(() => {
        navigator.clipboard.writeText = async () => { throw new DOMException('Denied', 'NotAllowedError'); };
    });
    await page.goto('http://localhost/');
    await page.evaluate(() => navigator.clipboard.writeText('sb-denied'));
    assert.equal(await page.locator('dialog input').inputValue(), 'sb-denied');
});


test('remote terminal pastes directly and drops pending text on a tab switch', async t => {
    const browser = await chromium.launch({executablePath: process.env.CHROMIUM_PATH});
    t.after(() => browser.close());
    const page = await browser.newPage();
    await page.route('http://dashboard.test/', route =>
        route.fulfill({path: path.join(__dirname, '../dist/index.html')}));
    await page.goto('http://dashboard.test/');
    await page.evaluate(() => document.body.append(document.createElement('textarea')));
    const field = page.locator('textarea');
    await field.fill('echo sample');
    await page.keyboard.press('Control+a');
    await page.keyboard.press('Control+c');
    await field.blur();
    await page.evaluate(() => window.aenvFocusTerminal(1));
    await page.keyboard.press('Control+v');
    assert.equal(await page.evaluate(() => window.aenvTakePaste(1)), 'echo sample');
    await page.keyboard.press('Control+Shift+v');
    assert.equal(await page.evaluate(() => window.aenvTakePaste(1)), 'echo sample');
    await page.keyboard.press('Control+v');
    await page.evaluate(() => window.aenvFocusTerminal(2));
    assert.equal(await page.evaluate(() => window.aenvTakePaste(2)), undefined);
    assert.equal(await page.locator('dialog').count(), 0);
});
