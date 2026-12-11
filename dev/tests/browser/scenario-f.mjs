import { launch, newPage, waitForPeerCount, check } from './helpers.mjs';

const results = [];
const browser = await launch();

try {
    const { context: c1, page: p1 } = await newPage(browser);
    const { context: c2, page: p2 } = await newPage(browser);
    await waitForPeerCount(p1, 1, 8000);
    await waitForPeerCount(p2, 1, 8000);

    // p1 sets a custom display name
    await p1.evaluate(() => {
        document.getElementById('display-name').textContent = 'Alpha Device';
        document.getElementById('display-name').dispatchEvent(new Event('blur', { bubbles: true }));
    });
    await p1.waitForTimeout(500);

    const seenByP2Before = await p2.evaluate(() =>
        document.querySelector('x-peers x-peer .name').textContent);
    check(results, 'custom name propagates before reload', seenByP2Before.includes('Alpha Device'), `got: ${seenByP2Before}`);

    // reload p1: identity + custom name must survive, and p2 must end up showing the custom name
    await p1.reload({ waitUntil: 'domcontentloaded' });
    await p1.waitForTimeout(2500);

    const ownName = await p1.evaluate(() => document.getElementById('display-name').textContent);
    check(results, 'own custom display name shown after reload', ownName.includes('Alpha Device'), `got: ${ownName}`);

    const seenByP2After = await p2.evaluate(() =>
        document.querySelector('x-peers x-peer .name').textContent);
    check(results, 'peers see the custom name after reload', seenByP2After.includes('Alpha Device'), `got: ${seenByP2After}`);

    await c1.close(); await c2.close();
} catch (e) {
    console.error('Scenario F error:', e.message);
    results.push({ name: 'scenario F execution', ok: false, extra: e.message });
}

await browser.close();
const failed = results.filter(r => !r.ok);
console.log(`\n${results.length - failed.length}/${results.length} scenario F checks passed`);
process.exit(failed.length ? 1 : 0);
