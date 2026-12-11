import assert from "node:assert";
import http from "node:http";
import { WebSocket } from 'ws';
import PairDropWsServer from '../../server/ws-server.js';

const PORT = 4777;
const server = http.createServer();
new PairDropWsServer(server, { rtcConfig: {}, wsFallback: true, ipv6Localize: false, debugMode: false });
await new Promise(r => server.listen(PORT, r));

function connect(ignorePings = false) {
    return new Promise((resolve, reject) => {
        const ws = new WebSocket(`ws://127.0.0.1:${PORT}/server?webrtc_supported=false`);
        const inbox = [];
        ws.on("message", d => {
            const m = JSON.parse(d.toString());
            inbox.push(m);
            if (ignorePings && m.type === "ping") return; // swallow pings -> half-open behavior
            if (m.type === "ping") ws.send(JSON.stringify({ type: "pong" }));
        });
        ws.on("open", () => resolve({ ws, inbox }));
        ws.on("error", reject);
    });
}
const waitFor = (inbox, type, timeout) => new Promise((resolve, reject) => {
    const t = setTimeout(() => reject(new Error("timeout " + type)), timeout);
    (function poll() {
        const m = inbox.find(x => x.type === type);
        if (m) { clearTimeout(t); resolve(m); } else setTimeout(poll, 20);
    })();
});

const a = await connect(false);
const b = await connect(true); // never answers pings
a.ws.send(JSON.stringify({ type: "join-ip-room" }));
await waitFor(a.inbox, "peers", 3000);
b.ws.send(JSON.stringify({ type: "join-ip-room" }));
await waitFor(a.inbox, "peer-joined", 3000);

const start = Date.now();
await waitFor(a.inbox, "peer-left", 8000);
const elapsed = Date.now() - start;
const leftCount = a.inbox.filter(m => m.type === "peer-left").length;
console.log(`half-open peer removed after ${elapsed}ms, peer-left count=${leftCount}`);
assert.ok(elapsed < 5000, `took ${elapsed}ms`);
assert.equal(leftCount, 1, "exactly one peer-left, no duplicates");

a.ws.close();
server.close();
setTimeout(() => process.exit(0), 100);
