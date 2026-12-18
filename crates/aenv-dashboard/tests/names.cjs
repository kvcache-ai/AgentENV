const {test} = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const {chromium} = require('playwright');

test('sandbox names survive reload and templates use their server names', {timeout: 25000}, async t => {
    const browser = await chromium.launch({executablePath: process.env.CHROMIUM_PATH});
    t.after(() => browser.close());
    const page = await browser.newPage({viewport: {width: 1280, height: 800}});
    page.setDefaultTimeout(6000);
    const errors = [];
    page.on('pageerror', e => errors.push(e.message));
    const starts = [];
    const writes = [];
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
            if (!req.List && !req.History) writes.push(req);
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
    // Old browser profiles may contain a template label from a previous version.
    await page.addInitScript(() => {
        const key = 'aenv.dashboard.names.fixture';
        if (!localStorage.getItem(key)) localStorage.setItem(key, JSON.stringify({'templateID:tpl-python':'Training'}));
    });
    const ready = listed('Templates');
    await page.addInitScript(() => localStorage.setItem('aenv.dashboard.api-key', 'fixture'));
    await page.goto('http://dashboard.test/dashboard/');
    await ready;
    const click = async (x, y, count = 1) => {
        await page.mouse.move(x, y);
        await page.waitForFunction(() => getComputedStyle(document.querySelector('canvas')).cursor === 'pointer');
        await page.mouse.click(x, y, {clickCount: count});
    };

    const key = 'aenv.dashboard.names.fixture';
    const labels = () => page.evaluate(k => JSON.parse(localStorage.getItem(k) || '{}'), key);
    const saved = (id, name) => page.waitForFunction(([k, id, name]) =>
        JSON.parse(localStorage.getItem(k) || '{}')[id] === name, [key, id, name]);
    await page.mouse.move(700, 354);
    await page.waitForFunction(() => getComputedStyle(document.querySelector('canvas')).cursor === 'pointer');
    await page.keyboard.press('ArrowDown');
    await page.keyboard.press('F2');
    await page.keyboard.type('   ');
    await page.keyboard.press('Enter');
    await page.keyboard.press('Escape');
    assert.equal((await labels())['sandboxID:sb-test'], undefined);
    await page.keyboard.press('F2');
    await page.keyboard.type('My sandbox');
    await page.keyboard.press('Enter');
    await saved('sandboxID:sb-test', 'My sandbox');

    const loaded = listed('Sandboxes');
    await page.reload();
    await loaded;
    // The restored label is wider than the original. Its pencil opens the editor.
    await click(411, 347);
    await page.keyboard.type('Temporary');
    await page.keyboard.press('Escape');
    assert.equal((await labels())['sandboxID:sb-test'], 'My sandbox');
    await click(411, 347);
    await click(910, 355); // Reset
    await page.waitForFunction(k => !JSON.parse(localStorage.getItem(k))['sandboxID:sb-test'], key);

    const templates = listed('Templates');
    await click(85, 184);
    await templates;
    // F2 must leave the selected template's Launch button usable.
    await page.keyboard.press('ArrowDown');
    await page.keyboard.press('F2');
    assert.deepEqual(writes, []);
    const refreshed = listed('Templates');
    await click(1155, 245);
    await refreshed;
    assert.equal(starts[0].template, 'tpl-python');
    assert.deepEqual(errors, []);
});
