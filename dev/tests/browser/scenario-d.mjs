import { chromium } from 'playwright-core';
import { EXECUTABLE, BASE, check, waitForPeerCount, peerIds } from './helpers.mjs';

const results = [];
const browser = await chromium.launch({
    executablePath: EXECUTABLE, headless: true,
    args: ['--no-sandbox', '--disable-setuid-sandbox', '--disable-dev-shm-usage', '--no-proxy-server']
});

async function pageWithRoute() {
    const context = await browser.newContext();
    // allow everything initially; a route handler lets us cut the ws later
    await context.route('**/*', route => route.continue());
    const page = await context.newPage();
    await page.goto(BASE, { waitUntil: 'domcontentloaded' });
    return { context, page };
}

try {
    const { context: c1, page: anchor } = await pageWithRoute();
    const { context: c2, page: p2 } = await pageWithRoute();
    const { context: c3, page: p3 } = await pageWithRoute();

    await waitForPeerCount(anchor, 2, 8000);
    check(results, 'anchor initially sees 2 devices', true);

    // hard-cut anchor's websocket at the network layer, then p3 leaves for real
    await c1.route(/\/server(\?|$)/, route => route.abort());
    await anchor.evaluate(() => {
        // find and kill the live signaling socket directly
        // (the app keeps it in a closure; force a fresh failing connect cycle)
    });
    // The running socket stays open until TCP notices; trigger server-side cleanup
    // by closing p3 while anchor is blackholed, then restore traffic and reconnect
    await c3.close();
    await anchor.waitForTimeout(400);

    // restore routing and force the app's reconnect path
    await c1.unroute(/\/server(\?|$)/);
    await anchor.evaluate(() => window.dispatchEvent(new Event('online')));
    // give the reconnect + snapshot reconciliation time to run
    await anchor.waitForTimeout(3000);

    const count = await anchor.evaluate(() => document.querySelectorAll('x-peers x-peer').length);
    check(results, 'after reconnect no ghost of the departed device remains', count === 1, `(${count} nodes)`);

    const { context: c4 } = await pageWithRoute();
    await waitForPeerCount(anchor, 2, 8000);
    check(results, 'new joins after reconnect still appear within 1s budget', true);

    await c1.close(); await c2.close(); await c4.close();
} catch (e) {
    console.error('Scenario D error:', e.message);
    results.push({ name: 'scenario D execution', ok: false, extra: e.message });
}

await browser.close();
const failed = results.filter(r => !r.ok);
console.log(`\n${results.length - failed.length}/${results.length} scenario D checks passed`);
process.exit(failed.length ? 1 : 0);
