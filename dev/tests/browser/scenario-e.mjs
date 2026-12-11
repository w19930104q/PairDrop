import { launch, newPage, waitForPeerCount, peerIds, check } from './helpers.mjs';

const results = [];
const browser = await launch();

try {
    const { context: c1, page: anchor } = await newPage(browser);
    const { context: c2, page: other } = await newPage(browser);
    await waitForPeerCount(anchor, 1, 8000);
    const [ipId] = await peerIds(anchor);
    check(results, 'one node per device in the ip room', true);

    // both join the same public room: same device, second room membership
    const roomId = 'abcde';
    await anchor.evaluate(rid => window.dispatchEvent(new CustomEvent('create-public-room', { detail: {} })), roomId);
    // simpler: drive via the app events the dialogs use
    await other.evaluate(rid => window.dispatchEvent(new CustomEvent('join-public-room', { detail: { roomId: rid, createIfInvalid: true } })), roomId);
    await anchor.evaluate(rid => window.dispatchEvent(new CustomEvent('join-public-room', { detail: { roomId: rid, createIfInvalid: true } })), roomId);
    await anchor.waitForTimeout(1500);

    const countAfterSecondRoom = await anchor.evaluate(() => document.querySelectorAll('x-peers x-peer').length);
    check(results, 'same device in two rooms still renders a single node', countAfterSecondRoom === 1, `(${countAfterSecondRoom})`);

    // other leaves the public room only: it remains in the ip room, node stays
    await other.evaluate(() => window.dispatchEvent(new Event('leave-public-room')));
    await anchor.waitForTimeout(1000);
    const stillThere = await anchor.evaluate(() => document.querySelectorAll('x-peers x-peer').length);
    check(results, 'leaving one room keeps the node while another membership exists', stillThere === 1, `(${stillThere})`);

    // now leave entirely
    await c2.close();
    await waitForPeerCount(anchor, 0, 8000);
    check(results, 'full departure removes the node with no ghost', (await peerIds(anchor)).length === 0);

    await c1.close();
} catch (e) {
    console.error('Scenario E error:', e.message);
    results.push({ name: 'scenario E execution', ok: false, extra: e.message });
}

await browser.close();
const failed = results.filter(r => !r.ok);
console.log(`\n${results.length - failed.length}/${results.length} scenario E checks passed`);
process.exit(failed.length ? 1 : 0);
