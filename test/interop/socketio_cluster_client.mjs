import assert from "node:assert/strict";
import { io as ioc } from "socket.io-client";

const NODE1_URL = process.env.NODE1_URL || "http://127.0.0.1:3101";
const NODE2_URL = process.env.NODE2_URL || "http://127.0.0.1:3102";
const EMITTER_URL = process.env.EMITTER_URL || "http://127.0.0.1:3103";

function waitEvent(sock, ev, timeoutMs = 4000) {
  return new Promise((resolve, reject) => {
    const t = setTimeout(() => reject(new Error(`timeout waiting for "${ev}"`)), timeoutMs);
    sock.once(ev, (...args) => {
      clearTimeout(t);
      resolve(args);
    });
  });
}

function connectClient(url) {
  return new Promise((resolve, reject) => {
    const s = ioc(url, {
      forceNew: true,
      transports: ["websocket"],
      reconnection: false,
    });
    const onReady = waitEvent(s, "ready");
    s.once("connect_error", reject);
    s.once("connect", async () => {
      try {
        const [nodeId] = await onReady;
        resolve({ sock: s, nodeId });
      } catch (e) {
        reject(e);
      }
    });
  });
}

async function run() {
  // Wait for cluster health.
  for (let i = 0; i < 40; i++) {
    try {
      const r = await fetch(`${EMITTER_URL}/health`);
      const j = await r.json();
      if (j.ready) {
        console.log(`Cluster ready: mode=${j.mode} counts=(${j.node1Count}, ${j.node2Count})`);
        break;
      }
    } catch {}
    await new Promise((r) => setTimeout(r, 100));
  }

  // 1. Connect real socket.io-client@4 clients to Node 1 and Node 2.
  const c1 = await connectClient(NODE1_URL);
  const c2 = await connectClient(NODE2_URL);
  assert.equal(c1.nodeId, "node-1");
  assert.equal(c2.nodeId, "node-2");

  // 2. Cross-node broadcast: Node 1 emits -> Node 2 JS client receives!
  const crossP = waitEvent(c2.sock, "cross-ev");
  await fetch(`${EMITTER_URL}/cross-node-emit`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ event: "cross-ev", text: "hello-from-node1" }),
  });
  const [crossText] = await crossP;
  assert.equal(crossText, "hello-from-node1");
  console.log("  [PASS] Cross-node broadcast: Node 1 -> socket.io-client@4 on Node 2");

  // 3. Standalone Redis Emitter (with binary Uint8Array) -> BOTH JS clients receive!
  const e1P = waitEvent(c1.sock, "from-emitter");
  const e2P = waitEvent(c2.sock, "from-emitter");
  const emitResp = await fetch(`${EMITTER_URL}/emit`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ event: "from-emitter", text: "standalone-hi" }),
  });
  assert.equal(emitResp.status, 200);
  const [t1, bin1] = await e1P;
  const [t2, bin2] = await e2P;
  assert.equal(t1, "standalone-hi");
  assert.equal(t2, "standalone-hi");
  assert.deepEqual(Array.from(bin1), [4, 5, 6]);
  assert.deepEqual(Array.from(bin2), [4, 5, 6]);
  console.log("  [PASS] Standalone Redis Emitter (with binary) -> JS clients on both Node 1 & Node 2");

  // 4. Standalone Redis Emitter serverSideEmit -> BOTH Go servers execute handler!
  const ssResp = await fetch(`${EMITTER_URL}/server-side-emit`, { method: "POST" });
  assert.equal(ssResp.status, 200);
  let ssEvents = [];
  for (let i = 0; i < 30; i++) {
    const r = await fetch(`${EMITTER_URL}/server-side-events`);
    ssEvents = await r.json();
    if (ssEvents.length >= 2) break;
    await new Promise((r) => setTimeout(r, 50));
  }
  assert.deepEqual([...ssEvents].sort(), ["node-1:reload-now", "node-2:reload-now"]);
  console.log("  [PASS] Standalone Redis Emitter serverSideEmit -> received by both Go servers");

  c1.sock.close();
  c2.sock.close();

  // 5. Cross-node Distributed Connection State Recovery with real socket.io-client@4!
  //    Connect to Node 1 -> receive initial offset -> drop transport -> offline room emit via standalone emitter ->
  //    reconnect to NODE 2 carrying pid+offset -> server restores same id, pid, rooms+data, recovered=true, and replays missed binary event!
  const sNode1 = ioc(NODE1_URL, {
    forceNew: true,
    transports: ["websocket"],
    reconnection: false,
  });
  const ready1P = waitEvent(sNode1, "ready");
  await new Promise((resolve, reject) => {
    sNode1.once("connect", resolve);
    sNode1.once("connect_error", reject);
  });
  await ready1P;
  const origId = sNode1.id;
  const origPid = sNode1._pid;
  const origOffset = sNode1._lastOffset;
  assert.ok(origId && origPid && origOffset, "expected id, pid, and offset from Node 1");
  assert.equal(sNode1.recovered, false);

  // Trigger recoverable transport drop on Node 1 (server already joined "room-dist" & set data user="alice").
  const discP = waitEvent(sNode1, "disconnect");
  sNode1.emit("drop-node1");
  const [discReason] = await discP;
  assert.equal(discReason, "transport close");
  sNode1.close();

  // While client is disconnected, standalone Redis Emitter emits binary event to "room-dist"!
  const offResp = await fetch(`${EMITTER_URL}/emit`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ event: "missed-dist", room: "room-dist", text: "from-offline" }),
  });
  assert.equal(offResp.status, 200);
  await new Promise((r) => setTimeout(r, 50));

  // Reconnect to NODE 2 (a DIFFERENT cluster node!) with recovery auth (pid + lastOffset)!
  const sNode2 = ioc(NODE2_URL, {
    forceNew: true,
    transports: ["websocket"],
    auth: {
      pid: origPid,
      offset: origOffset,
    },
    reconnection: false,
  });
  const missedP = waitEvent(sNode2, "missed-dist");
  await new Promise((resolve, reject) => {
    sNode2.once("connect", resolve);
    sNode2.once("connect_error", reject);
  });
  assert.equal(sNode2.id, origId, "cross-node recovered socket must keep original id");
  assert.equal(sNode2._pid, origPid, "cross-node recovered socket must keep original pid");
  const [missedText, missedBin] = await missedP;
  assert.equal(missedText, "from-offline");
  assert.deepEqual(Array.from(missedBin), [1, 2, 3]);

  const who = await new Promise((resolve) => {
    sNode2.emit("whoami", (user, sid, rooms, recovered, nodeId) =>
      resolve({ user, sid, rooms, recovered, nodeId })
    );
  });
  assert.equal(who.user, "alice");
  assert.equal(who.sid, origId);
  assert.equal(who.recovered, true);
  assert.equal(who.nodeId, "node-2");
  assert.ok(who.rooms.includes("room-dist"));
  sNode2.close();
  await new Promise((r) => setTimeout(r, 30));
  console.log("  [PASS] Cross-node Distributed Connection State Recovery (Node 1 -> Node 2, same id/pid, missed binary event replayed!)");

  // 6. Automatic socket.io-client@4 reconnection in a Redis cluster -> socket.recovered === true + missed binary event!
  const sAuto = ioc(NODE1_URL, {
    forceNew: true,
    transports: ["websocket"],
    reconnection: true,
    reconnectionDelay: 100,
    reconnectionDelayMax: 150,
  });
  const autoMissed = [];
  sAuto.on("missed-auto", (text, bin) => autoMissed.push([text, Array.from(bin)]));
  const autoReadyP = waitEvent(sAuto, "ready");
  await new Promise((resolve, reject) => {
    sAuto.once("connect", resolve);
    sAuto.once("connect_error", reject);
  });
  await autoReadyP;
  const autoOrigId = sAuto.id;
  assert.equal(sAuto.recovered, false);

  const autoReconnP = new Promise((resolve, reject) => {
    const t = setTimeout(() => reject(new Error("auto cluster recovery timeout")), 4000);
    sAuto.once("connect", () => {
      clearTimeout(t);
      resolve();
    });
  });
  sAuto.emit("drop-node1");
  await new Promise((r) => setTimeout(r, 40));
  await fetch(`${EMITTER_URL}/emit`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ event: "missed-auto", room: "room-dist", text: "auto-recovered" }),
  });
  await autoReconnP;
  assert.equal(sAuto.id, autoOrigId);
  assert.equal(sAuto.recovered, true);
  await new Promise((r) => setTimeout(r, 50));
  assert.deepEqual(autoMissed, [["auto-recovered", [1, 2, 3]]]);
  sAuto.close();
  console.log("  [PASS] Automatic cluster recovery (socket.recovered===true, same id, offline binary events replayed!)");

  console.log("ALL socket.io-client@4 Redis cluster & standalone emitter interop tests PASSED!");
}

run().catch((err) => {
  console.error("CLUSTER INTEROP FAILED:", err);
  process.exit(1);
});
