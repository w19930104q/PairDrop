# Tests

## Server integration tests

Pure Node.js, no browser required:

```bash
npm test
```

`ws-server.test.js` spins up the real WebSocket server on a random port and
verifies:

- join broadcasts reach room members immediately
- graceful disconnects emit `peer-left`
- ungraceful socket closes (no `disconnect` message) emit `peer-left` within 1s
- the server keeps no ghost room entries after joins/leaves
- peer ids stay unique across 100 devices even when display names collide
- leaving a public room is distinguishable from a full disconnect

`halfopen.test.mjs` additionally verifies that a peer which stops answering
keep-alive pings is removed within a few seconds via the backstop timer, with
exactly one `peer-left` notification (no duplicate cleanup).

## Browser end-to-end tests

The `browser/` folder uses Playwright (`playwright-core` is not bundled; install
it separately) against a running instance:

```bash
WS_FALLBACK=true PORT=3999 node server/index.js
# in another shell, with a Chromium available to Playwright:
node dev/tests/browser/scenario-a.mjs   # join/leave latency, identity, display name
node dev/tests/browser/scenario-b2.mjs  # 100-device rendering, disambiguation, batching
node dev/tests/browser/scenario-c.mjs   # relay latency and fan-out at 100 devices
node dev/tests/browser/scenario-d.mjs   # reconnect reconciliation, no ghosts
node dev/tests/browser/scenario-e.mjs   # one node per device across multiple rooms
node dev/tests/browser/scenario-f.mjs   # identity and display name survive reload
node dev/tests/browser/scenario-g.mjs   # same-browser multi-tab recognition
```

The browser tests drive the real served page. Scenario B/C combine one real
browser observer with 100 lightweight WebSocket clients, because running 100
full browser contexts on a single machine exhausts renderer resources before
the application behavior becomes the bottleneck.
