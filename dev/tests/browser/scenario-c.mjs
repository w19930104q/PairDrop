import { WebSocket } from 'ws';

const PORT = 3999;
const N = 100;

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
        if (m) { clearTimeout(t); resolve(m); } else setTimeout(poll, 2);
    })();
});

const clients = [];
for (let i = 0; i < N; i++) {
    const c = await wsConnect();
    c.ws.send(JSON.stringify({ type: 'join-ip-room' }));
    await waitFor(c.inbox, 'peers');
    clients.push(c);
}
console.log(`${N} devices joined`);

// baseline: two-client room relay latency (measure in a separate room via public room)
async function measureRelay() {
    const a = await wsConnect();
    const b = await wsConnect();
    a.ws.send(JSON.stringify({ type: 'create-public-room' }));
    const created = await waitFor(a.inbox, 'public-room-created');
    b.ws.send(JSON.stringify({ type: 'join-public-room', publicRoomId: created.roomId }));
    await waitFor(a.inbox, 'peer-joined');
    const bId = (await waitFor(b.inbox, 'display-name')).peerId;

    const samples = [];
    for (let i = 0; i < 20; i++) {
        const start = process.hrtime.bigint();
        a.ws.send(JSON.stringify({
            type: 'text', to: bId, roomType: 'public-id', roomId: created.roomId, text: 'hello'
        }));
        await waitFor(b.inbox, 'text');
        samples.push(Number(process.hrtime.bigint() - start) / 1e6);
    }
    a.ws.terminate(); b.ws.terminate();
    return samples;
}

// relay latency in an empty-ish room
const smallSamples = await measureRelay();

// now measure inside the crowded 100-device ip room: message from client 0 to client 1
const crowdedSamples = [];
const sender = clients[0];
const receiver = clients[1];
const receiverId = receiver.inbox.find(m => m.type === 'display-name').peerId;
// learn receiver's id as seen by sender: find via 'peers' snapshot of sender
const senderView = sender.inbox.find(m => m.type === 'peers');
const joinedInfo = sender.inbox.find(m => m.type === 'peer-joined');
const targetId = joinedInfo.peer.id;
const roomId = joinedInfo.roomId;
for (let i = 0; i < 20; i++) {
    const start = process.hrtime.bigint();
    sender.ws.send(JSON.stringify({
        type: 'text', to: targetId, roomType: 'ip', roomId: roomId, text: 'hi'
    }));
    await new Promise((resolve, reject) => {
        const t = setTimeout(() => reject(new Error('relay timeout at scale')), 5000);
        (function poll() {
            if (receiver.inbox.some(m => m.type === 'text' && m.sender?.id)) { clearTimeout(t); resolve(); }
            else setTimeout(poll, 2);
        })();
    });
    crowdedSamples.push(Number(process.hrtime.bigint() - start) / 1e6);
}

const stats = arr => {
    const sorted = [...arr].sort((a, b) => a - b);
    return {
        avg: arr.reduce((x, y) => x + y, 0) / arr.length,
        p95: sorted[Math.floor(sorted.length * 0.95)],
        max: sorted[sorted.length - 1]
    };
};
const small = stats(smallSamples);
const crowded = stats(crowdedSamples);
console.log('small room relay ms:', small);
console.log('100-device room relay ms:', crowded);

// join/leave fan-out latency in the crowded room: a new device joins, all 100 get peer-joined
const newcomer = await wsConnect();
const fanStart = process.hrtime.bigint();
newcomer.ws.send(JSON.stringify({ type: 'join-ip-room' }));
await Promise.all(clients.map(c => waitFor(c.inbox, 'peer-joined', 5000)));
const fanOutMs = Number(process.hrtime.bigint() - fanStart) / 1e6;
console.log(`fan-out of one join to ${N} devices: ${fanOutMs.toFixed(1)}ms`);

const leaveStart = process.hrtime.bigint();
newcomer.ws.terminate();
await Promise.all(clients.map(c => waitFor(c.inbox, 'peer-left', 5000)));
const leaveMs = Number(process.hrtime.bigint() - leaveStart) / 1e6;
console.log(`fan-out of one ungraceful leave to ${N} devices: ${leaveMs.toFixed(1)}ms`);

for (const c of clients) c.ws.terminate();

const pass = crowded.p95 < Math.max(50, small.p95 * 5) && fanOutMs < 1000 && leaveMs < 1000;
console.log(pass ? '\nSCENARIO C PASSED' : '\nSCENARIO C FAILED');
process.exit(pass ? 0 : 1);
