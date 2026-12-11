import { chromium } from 'playwright-core';
import { EXECUTABLE, BASE, check, waitForPeerCount } from './helpers.mjs';

const results = [];
const browser = await chromium.launch({
    executablePath: EXECUTABLE, headless: true,
    args: ['--no-sandbox', '--disable-setuid-sandbox', '--disable-dev-shm-usage', '--no-proxy-server']
});

try {
    // two pages in one context share localStorage -> same browser tabs
    const context = await browser.newContext();
    const tab1 = await context.newPage();
    await tab1.goto(BASE, { waitUntil: 'domcontentloaded' });
    const tab2 = await context.newPage();
    await tab2.goto(BASE, { waitUntil: 'domcontentloaded' });

    await waitForPeerCount(tab1, 1, 8000);
    const sameBrowserMarked = await tab1.evaluate(() =>
        document.querySelector('x-peers x-peer').classList.contains('type-same-browser'));
    check(results, 'peer in another tab of the same browser is marked', sameBrowserMarked);

    await tab2.close();
    await waitForPeerCount(tab1, 0, 8000);
    check(results, 'closing the other tab removes the entry', true);
    await context.close();
} catch (e) {
    console.error('Scenario G error:', e.message);
    results.push({ name: 'scenario G execution', ok: false, extra: e.message });
}

await browser.close();
const failed = results.filter(r => !r.ok);
console.log(`\n${results.length - failed.length}/${results.length} scenario G checks passed`);
process.exit(failed.length ? 1 : 0);
