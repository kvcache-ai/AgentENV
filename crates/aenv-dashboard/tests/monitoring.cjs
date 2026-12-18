// Run after make web with Playwright and Chromium installed.
const {test} = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const {chromium} = require('playwright');

test('workspace and cluster alerts act on their own sandbox IDs', async t => {
    const browser = await chromium.launch({executablePath: process.env.CHROMIUM_PATH});
    t.after(() => browser.close());
    const page = await browser.newPage({viewport: {width: 1280, height: 800}});
    page.setDefaultTimeout(8000);
    const errors = [];
    page.on('pageerror', error => errors.push(error.message));
    const guests = ['sb-inspect', 'sb-due'].map((sandboxID, i) => ({
        sandboxID, templateID: 'base', state: 'running',
        endAt: new Date(Date.now() + (i ? 120000 : 600000)).toISOString()
    }));
    const nodes = [{id: 'a', status: 'ready', metrics: {
        cpuCount: 4, cpuPercent: 25, memoryUsedBytes: 94, memoryTotalBytes: 100
    }}, {id: 'b', status: 'unhealthy'}];
    await page.route('**/*', route => {
        const url = new URL(route.request().url());
        if (url.pathname === '/dashboard/session') return route.fulfill({status: 204});
        if (url.pathname === '/dashboard/rpc') {
            const req = route.request().postDataJSON();
            if (req === 'ServiceLogs') {
                const rows = [{level: 'warn', message: 'Capacity below threshold',
                    fields: {service: 'aenv.service'}, timestamp: '2026-01-01T12:00:00Z'}];
                return route.fulfill({json: {Ok: {rows, endpoint: '', notice: 'Dashboard host'}}});
            }
            const rows = req.List === 'Sandboxes' ? guests : req.List === 'Nodes' ? nodes : [];
            return route.fulfill({json: {Ok: {rows, endpoint: 'fixture', notice: ''}}});
        }
        const file = url.pathname === '/dashboard/' ? 'index.html' : path.basename(url.pathname);
        return route.fulfill({path: path.join(__dirname, '../dist', file)});
    });
    // The two GPUI views share a canvas. Check actions by observing their RPCs.
    const response = key => page.waitForResponse(r =>
        r.url().endsWith('/rpc') && key in r.request().postDataJSON());
    const inventory = response('List');
    await page.addInitScript(() => localStorage.setItem('aenv.dashboard.api-key', 'fixture'));
    await page.goto('http://dashboard.test/dashboard/');
    await inventory;
    const click = async (x,y) => {
        await page.mouse.move(x,y);
        await page.waitForFunction(() => getComputedStyle(document.querySelector('canvas')).cursor === 'pointer');
        await page.mouse.click(x,y);
    };
    const services = page.waitForResponse(r =>
        r.url().endsWith('/rpc') && r.request().postDataJSON() === 'ServiceLogs');
    await click(92,449);
    await services;
    await page.evaluate(() => {
        window.addEventListener('copy', event => {
            window.logCopy = event.clipboardData.getData('text/plain');
        });
    });
    await page.mouse.move(439,270);
    await page.waitForFunction(() => getComputedStyle(document.querySelector('canvas')).cursor === 'text');
    await page.mouse.down();
    await page.mouse.move(660,270, {steps: 10});
    await page.mouse.up();
    await page.keyboard.press('Control+c');
    await page.waitForFunction(() => window.logCopy);
    assert.equal(await page.evaluate(() => window.logCopy), 'Capacity below threshold');
    const sandboxes = page.waitForResponse(r =>
        r.url().endsWith('/rpc') && r.request().postDataJSON().List === 'Sandboxes');
    await click(85,142);
    await sandboxes;
    const history = response('History');
    // The CPU cell used to open a separate details drawer.
    await click(750,351);
    assert.equal((await history).request().postDataJSON().History, 'sb-inspect');
    const processes = response('Processes');
    await click(380,141);
    assert.equal((await processes).request().postDataJSON().Processes, 'sb-inspect');
    const logs = response('Logs');
    await click(620,141);
    assert.equal((await logs).request().postDataJSON().Logs, 'sb-inspect');
    await page.keyboard.press('Escape');
    const refresh = response('List');
    await click(82,355);
    await refresh;
    await click(1197,613);
    const change = response('Timeout');
    await click(811,454);
    assert.deepEqual((await change).request().postDataJSON().Timeout, ['sb-due',1800]);
    assert.deepEqual(errors, []);
});
