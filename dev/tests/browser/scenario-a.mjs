import { launch, newPage, waitForPeerCount, peerIds, check } from './helpers.mjs';

const results = [];
const browser = await launch();

try {
    const { context: c1, page: p1 } = await newPage(browser);
    await waitForPeerCount(p1, 0);

    const { context: c2, page: p2 } = await newPage(browser);

    const t0 = Date.now();
    await waitForPeerCount(p1, 1, 3000);
    const appearMs = Date.now() - t0;
    check(results, 'new device appears in room list within 1s', appearMs < 1000, `(${appearMs}ms)`);

    check(results, 'both devices see each other',
        (await peerIds(p1)).length === 1 && (await peerIds(p2)).length === 1);

    await p1.waitForSelector('x-peers x-peer:not(.connecting)', { timeout: 5000 });
    check(results, 'peer leaves connecting state after p2p channel opens', true);

    // identity persistence
    await p1.reload({ waitUntil: 'domcontentloaded' });
    await waitForPeerCount(p1, 1, 5000);
    const ownId = await p1.evaluate(() => sessionStorage.getItem('peer_id'));
    check(results, 'own peer_id persists across refresh', !!ownId);
    check(results, 'same id is still what peers see', (await peerIds(p2))[0] === ownId);

    // display name persistence
    await p1.evaluate(() => {
        const el = document.getElementById('display-name');
        el.textContent = 'My Custom Device';
        el.dispatchEvent(new Event('blur', { bubbles: true }));
    });
    await p1.waitForTimeout(300);
    const savedName = await p1.evaluate(() => document.getElementById('display-name').textContent);
    check(results, 'edited display name is shown immediately', savedName.includes('My Custom Device'));
    await p1.reload({ waitUntil: 'domcontentloaded' });
    await p1.waitForTimeout(800);
    const nameAfterReload = await p1.evaluate(() => document.getElementById('display-name').textContent);
    check(results, 'edited display name persists across refresh', nameAfterReload.includes('My Custom Device'), `got: "${nameAfterReload}"`);

    // ungraceful leave
    const t1 = Date.now();
    await c2.close();
    await waitForPeerCount(p1, 0, 3000);
    const disappearMs = Date.now() - t1;
    check(results, 'offline device disappears within 1s', disappearMs < 1000, `(${disappearMs}ms)`);
    check(results, 'no ghost entries remain in DOM', (await p1.$$('x-peers x-peer')).length === 0);

    await c1.close();
} catch (e) {
    console.error('Scenario A error:', e.message);
    results.push({ name: 'scenario A execution', ok: false, extra: e.message });
}

await browser.close();
const failed = results.filter(r => !r.ok);
console.log(`\n${results.length - failed.length}/${results.length} scenario A checks passed`);
process.exit(failed.length ? 1 : 0);
