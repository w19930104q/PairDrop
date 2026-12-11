import { WebSocket } from 'ws';
import { launch, newPage, waitForPeerCount, peerIds, peerNames, check } from './helpers.mjs';

const results = [];
const PORT = 3999;

function wsConnect() {
    return new Promise((resolve, reject) => {
        const ws = new WebSocket(`ws://127.0.0.1:${PORT}/server?webrtc_supported=true`);
        const inbox = [];
        ws.on('message', d => {
        const m = JSON.parse(d.toString());
        inbox.push(m);
        if (m.type === 'ping') ws.send(JSON.stringify({ type: 'pong' }));
    });
        ws.on('open', () => resolve({ ws, inbox }));
        ws.on('error', reject);
    });
}
const waitFor = (inbox, type, timeout = 5000) => new Promise((resolve, reject) => {
    const t = setTimeout(() => reject(new Error('timeout ' + type)), timeout);
    (function poll() {
        const m = inbox.find(x => x.type === type);
        if (m) { clearTimeout(t); resolve(m); } else setTimeout(poll, 5);
    })();
});

const crowd = [];
const browser = await launch();
try {
    const t0 = Date.now();
    for (let i = 0; i < 100; i++) {
        const c = await wsConnect();
        c.ws.send(JSON.stringify({ type: 'join-ip-room' }));
        await waitFor(c.inbox, 'peers');
        crowd.push(c);
    }
    console.log(`  100 ws devices joined in ${Date.now() - t0}ms`);

    const { context: anchorCtx, page: anchor } = await newPage(browser);
    await waitForPeerCount(anchor, 100, 15000);
    check(results, '100 devices all rendered in the real page', true);

    const names = await peerNames(anchor);
    check(results, 'rendered peer labels are all unique', new Set(names).size === names.length,
        `(${new Set(names).size} unique of ${names.length})`);
    const ids = await peerIds(anchor);
    check(results, 'rendered peer node ids are all unique', new Set(ids).size === ids.length);

    const collisionHandled = await anchor.evaluate(async () => {
        const nodes = [...document.querySelectorAll('x-peers x-peer')];
        const id0 = nodes[0].id, id1 = nodes[1].id;
        window.dispatchEvent(new CustomEvent('peer-display-name-changed', { detail: { peerId: id0, displayName: 'Same Name' } }));
        window.dispatchEvent(new CustomEvent('peer-display-name-changed', { detail: { peerId: id1, displayName: 'Same Name' } }));
        await new Promise(r => requestAnimationFrame(() => requestAnimationFrame(r)));
        const labels = [id0, id1].map(id => document.getElementById(id).querySelector('.name').textContent);
        return labels[0] !== labels[1] && labels.every(l => l.startsWith('Same Name ('));
    });
    check(results, 'same-name devices get distinct suffixes', collisionHandled);

    const frameCost = await anchor.evaluate(async () => {
        const start = performance.now();
        for (let i = 0; i < 100; i++) {
            window.dispatchEvent(new CustomEvent('peer-joined', {
                detail: { peer: { id: '00000000-0000-0000-0000-' + String(i).padStart(12, '0'), name: { displayName: 'X', deviceName: 'D' }, rtcSupported: true }, roomType: 'ip', roomId: 'x' }
            }));
        }
        await new Promise(r => requestAnimationFrame(() => requestAnimationFrame(r)));
        return performance.now() - start;
    });
    check(results, 'burst of 100 joins coalesces into one rendered frame', frameCost < 100, `(${Math.round(frameCost)}ms)`);
    await waitForPeerCount(anchor, 200, 5000);
    const totalAfterBurst = await anchor.evaluate(() => document.querySelectorAll('x-peers x-peer').length);
    check(results, 'burst produced exactly 100 additional nodes', totalAfterBurst === 200, `(${totalAfterBurst})`);

    const t1 = Date.now();
    for (let i = 0; i < 50; i++) crowd[i].ws.terminate();
    await waitForPeerCount(anchor, 150, 15000);
    check(results, '50 ungraceful leaves reflected promptly', Date.now() - t1 < 5000, `(${Date.now() - t1}ms)`);

    for (let i = 50; i < 100; i++) crowd[i].ws.terminate();
    await waitForPeerCount(anchor, 100, 15000);
    check(results, 'all simulated devices removed, only synthetic nodes remain', (await peerIds(anchor)).length === 100);

    await anchorCtx.close();
} catch (e) {
    console.error('Scenario B error:', e.message);
    results.push({ name: 'scenario B execution', ok: false, extra: e.message });
}

await browser.close();
for (const c of crowd) { try { c.ws.terminate(); } catch {} }
const failed = results.filter(r => !r.ok);
console.log(`\n${results.length - failed.length}/${results.length} scenario B checks passed`);
process.exit(failed.length ? 1 : 0);
