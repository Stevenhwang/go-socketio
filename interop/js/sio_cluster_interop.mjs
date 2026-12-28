import { createRequire } from "node:module";
import { describe, it, summary, assert, sleep, onceEvent } from "./tiny-test.mjs";

const require = createRequire(import.meta.url);
const { io } = require("socket.io-client");

const cfg = JSON.parse(process.argv[2]);

function connectSIO(url, opts = {}) {
  return new Promise((resolve, reject) => {
    const s = io(url, {
      transports: ["websocket"],
      reconnection: false,
      forceNew: true,
      timeout: 5000,
      ...opts,
    });
    const t = setTimeout(() => { s.disconnect(); reject(new Error("connect timeout " + url)); }, 5000);
    s.once("connect", () => { clearTimeout(t); resolve(s); });
    s.once("connect_error", (e) => { clearTimeout(t); s.disconnect(); reject(e); });
  });
}

function emitAck(socket, ev, ...args) {
  return new Promise((resolve, reject) => {
    const t = setTimeout(() => reject(new Error("ack timeout on " + ev)), 4000);
    socket.emit(ev, ...args, (...res) => { clearTimeout(t); resolve(res); });
  });
}

await (async () => {
  await describe("Official socket.io-client <-> Go Redis Cluster (Pub/Sub, EmitWithAck, FetchSockets, Emitter, Cross-Node CSR)", async () => {
    await it("cross-node broadcast (text + binary), EmitWithAck, FetchSockets/RemoteSocket, and standalone ClusterEmitter", async () => {
      const cA = await connectSIO(cfg.node1Url);
      const cB = await connectSIO(cfg.node2Url);
      const cC = await connectSIO(cfg.node2Url);
      try {
        assert.equal((await emitAck(cA, "serverCount"))[0], 2);
        assert.equal((await emitAck(cB, "serverCount"))[0], 2);

        await emitAck(cA, "join", "room-1");
        await emitAck(cB, "join", "room-1");
        await emitAck(cC, "join", "room-2");

        // 1. Cross-node broadcast with text + binary payload from Node 1 -> cA (Node 1) & cB (Node 2), NOT cC (room-2).
        const gotA = [];
        const gotB = [];
        const gotC = [];
        cA.on("cluster-ev", (...a) => gotA.push(a));
        cB.on("cluster-ev", (...a) => gotB.push(a));
        cC.on("cluster-ev", (...a) => gotC.push(a));

        const bin = Buffer.from([0xde, 0xad, 0xbe, 0xef]);
        await emitAck(cA, "clusterBroadcast", "room-1", "cluster-ev", "hi-cluster", bin);
        await sleep(80);
        assert.equal(gotA.length, 1);
        assert.equal(gotA[0][0], "hi-cluster");
        assert.deepEqual(Buffer.from(gotA[0][1]), bin);
        assert.equal(gotB.length, 1);
        assert.equal(gotB[0][0], "hi-cluster");
        assert.deepEqual(Buffer.from(gotB[0][1]), bin);
        assert.equal(gotC.length, 0);

        // 2. Cross-node EmitWithAck from Node 1 -> BOTH cA (Node 1) and cB (Node 2) reply!
        cA.on("ask-cluster", (v, cb) => cb("A:" + v));
        cB.on("ask-cluster", (v, cb) => cb("B:" + v));
        const [ackResps] = await emitAck(cA, "clusterBroadcastWithAck", "room-1", "ask-cluster", "ping");
        assert.ok(Array.isArray(ackResps));
        assert.deepEqual([...ackResps].sort(), ["A:ping", "B:ping"]);

        // 3. Cross-node FetchSockets + RemoteSocket.Emit & EmitWithAck from Node 1 -> cB on Node 2!
        await sleep(40);
        const [allIds] = await emitAck(cA, "fetchAll");
        assert.equal(allIds.length, 3);
        assert.ok(allIds.includes(cA.id));
        assert.ok(allIds.includes(cB.id));
        assert.ok(allIds.includes(cC.id));

        const directP = onceEvent(cB, "remote-direct");
        cB.on("remote-ask", (msg, cb) => cb("cB-ack:" + msg));
        const [remoteAck] = await emitAck(cA, "remoteEmitAndAck", cB.id, "remote-ask", "cross-node");
        assert.equal(remoteAck, "cB-ack:cross-node");
        assert.equal((await directP)[0], "hi-from-n1");

        // 4. Standalone Go ClusterEmitter broadcasts text + binary to room-1 across BOTH Go nodes!
        const gotEmA = [];
        const gotEmB = [];
        const gotEmC = [];
        cA.on("from-go-emitter", (...a) => gotEmA.push(a));
        cB.on("from-go-emitter", (...a) => gotEmB.push(a));
        cC.on("from-go-emitter", (...a) => gotEmC.push(a));

        await fetch(`${cfg.triggerBaseUrl}/emitter-broadcast`);
        await sleep(100);
        assert.equal(gotEmA.length, 1);
        assert.equal(gotEmA[0][0], "emitter-hello");
        assert.deepEqual(Buffer.from(gotEmA[0][1]), Buffer.from([0xde, 0xad]));
        assert.equal(gotEmB.length, 1);
        assert.equal(gotEmB[0][0], "emitter-hello");
        assert.deepEqual(Buffer.from(gotEmB[0][1]), Buffer.from([0xde, 0xad]));
        assert.equal(gotEmC.length, 0);
      } finally {
        cA.disconnect();
        cB.disconnect();
        cC.disconnect();
      }
    });

    await it("cross-node Connection State Recovery with official socket.io-client (Node 2 -> auto-reconnects on Node 1)", async () => {
      await fetch(`${cfg.triggerBaseUrl}/capture-d-on-node2`);

      const missedN1 = [];
      const missedEm = [];
      const missedOther = [];

      // Connect official socket.io-client to Node 2 with auto-reconnection enabled.
      const node1Parsed = new URL(cfg.node1Url);
      const cD = await connectSIO(cfg.node2Url, {
        reconnection: true,
        reconnectionDelay: 150,
        reconnectionDelayMax: 200,
      });
      try {
        assert.equal(cD.recovered, false);
        const origId = cD.id;
        await emitAck(cD, "join", "vip");

        const initP = onceEvent(cD, "init-ready");
        const [idCheck] = await emitAck(cD, "initOffset");
        assert.equal(idCheck, origId);
        await initP;

        assert.ok(cD._pid && cD._pid.length > 0, "expected client to record _pid");
        assert.ok(cD._lastOffset && cD._lastOffset.length > 0, "expected client to record _lastOffset");

        cD.on("missed-from-n1", (b) => missedN1.push(Buffer.from(b)));
        cD.on("missed-from-emitter", (s) => missedEm.push(s));
        cD.on("missed-other", (s) => missedOther.push(s));

        // When Node 2 closes cD's transport, emit missed events on Node 1 + ClusterEmitter while offline,
        // and point cD's Manager URI to Node 1 so official socket.io-client automatically reconnects to Node 1!
        const recoveredP = new Promise((resolve, reject) => {
          const t = setTimeout(() => reject(new Error("timeout waiting for cross-node CSR recovery on Node 1")), 4000);
          let triggered = false;
          cD.on("disconnect", async () => {
            if (!triggered) {
              triggered = true;
              // Redirect the Manager's next reconnect attempt from Node 2 -> Node 1!
              cD.io.uri = cfg.node1Url;
              cD.io.opts.hostname = node1Parsed.hostname;
              cD.io.opts.host = node1Parsed.host;
              cD.io.opts.port = Number(node1Parsed.port);
              await fetch(`${cfg.triggerBaseUrl}/trigger-cross-node-csr`);
            }
          });
          cD.on("connect", () => {
            if (cD.recovered) {
              clearTimeout(t);
              resolve();
            }
          });
        });

        await emitAck(cD, "dropRecoverable");
        await recoveredP;
        await sleep(60);

        assert.equal(cD.recovered, true, "expected official socket.io-client socket.recovered === true on Node 1");
        assert.equal(cD.id, origId, "expected original socket.id restored on Node 1");
        assert.equal(missedN1.length, 1, `expected 1 missed-from-n1 binary event, got ${missedN1.length}`);
        assert.deepEqual(missedN1[0], Buffer.from([0x11, 0x22, 0x33]));
        assert.deepEqual(missedEm, ["from-worker"]);
        assert.deepEqual(missedOther, []);

        // Verify Go Node 1 restored original SID, rooms, AND binary Socket.Data from RedisSessionStore!
        const [info] = await emitAck(cD, "getServerInfo");
        assert.equal(info.id, origId);
        assert.equal(info.recovered, true);
        assert.ok(info.rooms.includes("vip"), `expected vip room restored on Node 1, got ${JSON.stringify(info.rooms)}`);
        assert.equal(info.data.origin, "node2");
        assert.deepEqual(Buffer.from(info.data.blob), Buffer.from([4, 5, 6]));
      } finally {
        cD.disconnect();
      }
    });
  });

  summary();
})();
