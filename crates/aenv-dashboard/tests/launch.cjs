const {test} = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const {chromium} = require('playwright');

test('one click launches the displayed source without the creation form', {timeout: 25000}, async t => {
    const browser = await chromium.launch({executablePath: process.env.CHROMIUM_PATH});
    t.after(() => browser.close());
    const page = await browser.newPage({viewport: {width: 1280, height: 800}});
    page.setDefaultTimeout(6000);
    const errors = [];
    page.on('pageerror', e => errors.push(e.message));
    const starts = [];
    const inventory = {
        Templates: [
            {templateID: 'tpl-python', names: ['python'], buildStatus: 'ready', cpuCount: 2, memoryMB: 2048},
            {templateID: 'tpl-base', names: ['base'], buildStatus: 'ready', cpuCount: 2, memoryMB: 2048},
        ],
        Snapshots: [{snapshotID: 'snap-a', names: ['checkpoint'], snapshotType: 'distributed'}],
        Sandboxes: [{sandboxID: 'sb-test', templateID: 'tpl-python', state: 'running'}],
    };
    await page.route('**/*', route => {
        const url = new URL(route.request().url());
        if (url.pathname === '/dashboard/session') return route.fulfill({status: 204});
        if (url.pathname === '/dashboard/rpc') {
            const req = route.request().postDataJSON();
            const reply = {rows: inventory[req.List] || [], endpoint: 'fixture', notice: ''};
            if (req.Start) {
                starts.push(req.Start);
                reply.created_id = 'sb-new';
                reply.notice = 'Started sb-new';
            }
            return route.fulfill({json: {Ok: reply}});
        }
        return route.fulfill({path: path.join(__dirname, '../dist', url.pathname === '/dashboard/' ? 'index.html' : path.basename(url.pathname))});
    });
    const listed = name => page.waitForResponse(r => r.url().endsWith('/rpc') &&
        r.request().postDataJSON().List === name);
    const ready = listed('Templates');
    await page.addInitScript(() => localStorage.setItem('aenv.dashboard.api-key', 'fixture'));
    await page.goto('http://dashboard.test/dashboard/');
    await ready;
    const click = async (x, y, count = 1) => {
        await page.mouse.move(x, y);
        await page.waitForFunction(() => getComputedStyle(document.querySelector('canvas')).cursor === 'pointer');
        await page.mouse.click(x, y, {clickCount: count});
    };

    // A successful start refreshes the current inventory. No form submission
    // or other click should be necessary, even for a snapshot.
    const launch = async (list, x, y, template, count = 1) => {
        const refreshed = listed(list);
        const before = starts.length;
        await click(x, y, count);
        await refreshed;
        assert.deepEqual(starts.slice(before), [{template, timeout: 300, volume: '', path: ''}]);
    };
    const navigate = async (list, y) => {
        const refreshed = listed(list);
        await click(85, y);
        await refreshed;
    };
    await launch('Sandboxes', 1200, 92, 'tpl-base', 2);
    await navigate('Templates', 184);
    await launch('Templates', 1155, 245, 'tpl-python');
    await navigate('Snapshots', 230);
    await launch('Snapshots', 1155, 245, 'snap-a');
    await navigate('Sandboxes', 145);
    await launch('Sandboxes', 1200, 92, 'tpl-python');
    const options = listed('Templates');
    await click(1020, 92);
    await options;
    assert.equal(starts.length, 4);
    assert.deepEqual(errors, []);
});
