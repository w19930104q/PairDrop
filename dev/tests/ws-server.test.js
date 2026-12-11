import assert from "node:assert";
import http from "node:http";
import { WebSocket } from "ws";
import PairDropWsServer from "../../server/ws-server.js";

const PORT = 3999 + Math.floor(Math.random() * 100);
const conf = {
    rtcConfig: { iceServers: [] },
    wsFallback: true,
    ipv6Localize: false,
    debugMode: false
};

const server = http.createServer();
const wsServer = new PairDropWsServer(server, conf);

await new Promise(resolve => server.listen(PORT, resolve));

let passed = 0;
function test(name, fn) {
    return fn().then(() => {
        passed++;
        console.log(`  ok - ${name}`);
    });
}

function connect() {
    return new Promise((resolve, reject) => {
        const ws = new WebSocket(`ws://127.0.0.1:${PORT}/server?webrtc_supported=false`);
        const inbox = [];
        ws.on("message", data => {
            const m = JSON.parse(data.toString());
            inbox.push(m);
            if (m.type === "ping") ws.send(JSON.stringify({ type: "pong" }));
        });
        ws.on("open", () => resolve({ ws, inbox }));
        ws.on("error", reject);
    });
}

function waitFor(inbox, type, timeout = 1000) {
    return new Promise((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error(`timeout waiting for ${type}`)), timeout);
        (function poll() {
            const msg = inbox.find(m => m.type === type);
            if (msg) {
                clearTimeout(timer);
                resolve(msg);
            } else {
                setTimeout(poll, 5);
            }
        })();
    });
}

function waitForAll(inbox, type, count, timeout = 2000) {
    return new Promise((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error(`timeout waiting for ${count}x ${type}, got ${inbox.filter(m => m.type === type).length}`)), timeout);
        (function poll() {
            if (inbox.filter(m => m.type === type).length >= count) {
                clearTimeout(timer);
                resolve();
            } else {
                setTimeout(poll, 5);
            }
        })();
    });
}

function joinIpRoom(client) {
    client.ws.send(JSON.stringify({ type: "join-ip-room" }));
    return waitFor(client.inbox, "peers");
}

function joinPublicRoom(client, roomId) {
    client.ws.send(JSON.stringify({ type: "join-public-room", publicRoomId: roomId }));
    return waitFor(client.inbox, "peers");
}

try {
    // 1. joining peer is announced to room members within 1s
    await test("peer join is broadcast immediately", async () => {
        const a = await connect();
        const b = await connect();
        await joinIpRoom(a);
        await joinIpRoom(b);

        const joined = await waitFor(a.inbox, "peer-joined");
        assert.ok(joined.peer.id && joined.peer.name.displayName);
        assert.ok(joined.peer.name.deviceName);
        a.ws.close();
        b.ws.close();
    });

    // 2. graceful disconnect removes the peer via peer-left
    await test("graceful disconnect sends peer-left with disconnect flag", async () => {
        const a = await connect();
        const b = await connect();
        await joinIpRoom(a);
        await joinIpRoom(b);
        await waitFor(a.inbox, "peer-joined");

        b.ws.send(JSON.stringify({ type: "disconnect" }));
        const left = await waitFor(a.inbox, "peer-left");
        assert.equal(left.disconnect, true);
        assert.ok(left.peerId);
        a.ws.close();
    });

    // 3. ungraceful socket close (no disconnect message) still removes quickly
    await test("ungraceful socket close emits peer-left quickly", async () => {
        const a = await connect();
        const b = await connect();
        await joinIpRoom(a);
        await joinIpRoom(b);
        await waitFor(a.inbox, "peer-joined");

        const start = Date.now();
        b.ws.terminate();
        const left = await waitFor(a.inbox, "peer-left", 2000);
        const elapsed = Date.now() - start;
        assert.equal(left.disconnect, true);
        assert.ok(elapsed < 1000, `peer-left took ${elapsed}ms, expected < 1000ms`);
        a.ws.close();
    });

    // 4. server keeps no ghost entries after many joins/leaves
    await test("room state is empty after all peers leave", async () => {
        const clients = [];
        const anchor = await connect();
        await joinIpRoom(anchor);

        for (let i = 0; i < 20; i++) {
            const c = await connect();
            await joinIpRoom(c);
            clients.push(c);
        }
        await waitForAll(anchor.inbox, "peer-joined", 20);

        for (const c of clients) c.ws.terminate();
        await waitForAll(anchor.inbox, "peer-left", 20, 4000);

        const roomKey = anchor.ws._socket ? undefined : undefined;
        // inspect internal state through the ws server instance
        const ipRooms = Object.entries(wsServer._rooms)
            .filter(([id]) => typeof id === "string" && id.includes("."))
            .map(([, room]) => room);
        for (const room of ipRooms) {
            if (room[Object.keys(room)[0]]) {
                // only the anchor may remain
                assert.equal(Object.keys(room).length, 1);
            }
        }
        anchor.ws.close();
    });

    // 5. each peer has a unique id even when display names collide
    await test("peer ids are unique across 100 devices", async () => {
        const anchor = await connect();
        await joinIpRoom(anchor);
        const crowd = [];
        for (let i = 0; i < 100; i++) {
            const c = await connect();
            await joinIpRoom(c);
            crowd.push(c);
        }
        await waitForAll(anchor.inbox, "peer-joined", 100, 8000);

        const ids = anchor.inbox.filter(m => m.type === "peer-joined").map(m => m.peer.id);
        assert.equal(new Set(ids).size, 100);

        const names = anchor.inbox.filter(m => m.type === "peer-joined").map(m => m.peer.name.displayName);
        // generated names are expected to collide sometimes; ids must not
        console.log(`    distinct display names among 100: ${new Set(names).size}`);

        for (const c of crowd) c.ws.terminate();
        anchor.ws.close();
    });

    // 6. public room leave (non-disconnect) notifies remaining peers
    await test("leaving a public room notifies remaining members", async () => {
        const a = await connect();
        const b = await connect();
        a.ws.send(JSON.stringify({ type: "create-public-room" }));
        const created = await waitFor(a.inbox, "public-room-created");
        await joinPublicRoom(b, created.roomId);
        await waitFor(a.inbox, "peer-joined");

        b.ws.send(JSON.stringify({ type: "leave-public-room" }));
        const publicLeft = await new Promise((resolve, reject) => {
            const timer = setTimeout(() => reject(new Error("no public-id peer-left")), 1000);
            (function poll() {
                const msg = a.inbox.find(m => m.type === "peer-left" && m.roomType === "public-id");
                if (msg) { clearTimeout(timer); resolve(msg); } else setTimeout(poll, 5);
            })();
        });
        assert.equal(publicLeft.disconnect, false);
        a.ws.close();
        b.ws.close();
    });

    console.log(`\n${passed} server tests passed`);
} finally {
    server.close();
    setTimeout(() => process.exit(0), 100);
}
