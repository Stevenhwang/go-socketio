import assert from "node:assert/strict";
import { io as ioc, Manager } from "socket.io-client";

const BASE_URL = process.env.SIO_URL || "http://127.0.0.1:3000";
const FEATURES_URL = process.env.SIO_FEATURES_URL || "http://127.0.0.1:3001";
const RECOVERY_URL = process.env.SIO_RECOVERY_URL || "http://127.0.0.1:3002";

function connect(url, opts = {}) {
  return new Promise((resolve, reject) => {
    const timeout = setTimeout(() => reject(new Error("connect timeout")), 5000);
    const socket = ioc(url, { reconnection: false, ...opts });
    socket.once("connect", () => {
      clearTimeout(timeout);
      resolve(socket);
    });
    socket.once("connect_error", (err) => {
      clearTimeout(timeout);
      reject(err);
    });
  });
}

async function waitEvent(socket, event) {
  return new Promise((resolve, reject) => {
    const t = setTimeout(() => reject(new Error(`timeout waiting for ${event}`)), 3000);
    socket.once(event, (...args) => {
      clearTimeout(t);
      resolve(args);
    });
  });
}

async function waitUpgrade(socket) {
  if (socket.io.engine.transport.name === "websocket") return;
  await new Promise((resolve, reject) => {
    const t = setTimeout(() => reject(new Error("upgrade timeout")), 3000);
    socket.io.engine.once("upgrade", () => {
      clearTimeout(t);
      resolve();
    });
  });
}

async function run() {
  if (process.env.SKIP_PROTOCOL !== "1") {
    console.log("Running socket.io-client@4 protocol interop tests against", BASE_URL);

  // 1. Default polling -> WebSocket upgrade + auth + text/binary events & acks
  {
    const socket = ioc(BASE_URL, {
      transports: ["polling", "websocket"],
      auth: { token: "demo-token" },
      query: { room: "lobby" },
      extraHeaders: { "X-Test-Client": "sio4" },
      reconnection: false,
    });
    const authEventP = waitEvent(socket, "auth");
    await new Promise((resolve, reject) => {
      socket.once("connect", resolve);
      socket.once("connect_error", reject);
    });
    assert.ok(socket.id);
    assert.ok(
      socket.io.engine.transport.name === "polling" ||
        socket.io.engine.transport.name === "websocket",
    );
    const [authPayload] = await authEventP;
    assert.deepEqual(authPayload, { token: "demo-token" });

    // Plain event
    const backP = waitEvent(socket, "message-back");
    socket.emit("message", 1, "two", { three: [true] });
    assert.deepEqual(await backP, [1, "two", { three: [true] }]);

    // Event with ACK (first ack id from JS client is 0!)
    const ackRes = await new Promise((resolve) => {
      socket.emit("message-with-ack", 10, "abc", (a, b) => resolve([a, b]));
    });
    assert.deepEqual(ackRes, [10, "abc"]);

    // Binary event
    const binBackP = waitEvent(socket, "message-back");
    socket.emit("message", new Uint8Array([1, 2, 3]), new Uint8Array([4, 5, 6]));
    const [b1, b2] = await binBackP;
    assert.deepEqual(Array.from(b1), [1, 2, 3]);
    assert.deepEqual(Array.from(b2), [4, 5, 6]);

    // Binary ACK
    const binAckRes = await new Promise((resolve) => {
      socket.emit("message-with-ack", new Uint8Array([7, 8]), (b) => resolve(b));
    });
    assert.deepEqual(Array.from(binAckRes), [7, 8]);

    // Upgrade to WebSocket and repeat binary + ack
    await waitUpgrade(socket);
    assert.equal(socket.io.engine.transport.name, "websocket");
    const wsBinAck = await new Promise((resolve) => {
      socket.emit("message-with-ack", new Uint8Array([42, 43]), (b) => resolve(b));
    });
    assert.deepEqual(Array.from(wsBinAck), [42, 43]);
    socket.disconnect();
    console.log("  [PASS] polling -> WS upgrade + auth + events + ack 0 + binary event/ack");
  }

  // 2. Polling-only with forceBase64: true
  {
    const socket = await connect(BASE_URL, {
      transports: ["polling"],
      forceBase64: true,
    });
    assert.equal(socket.io.engine.transport.name, "polling");
    const binAck = await new Promise((resolve) => {
      socket.emit("message-with-ack", new Uint8Array([11, 12, 13]), (b) => resolve(b));
    });
    assert.deepEqual(Array.from(binAck), [11, 12, 13]);
    socket.disconnect();
    console.log("  [PASS] polling-only + forceBase64 binary ack");
  }

  // 3. Multi-namespace multiplexing on single Engine.IO connection
  {
    const mgr = new Manager(BASE_URL, { transports: ["websocket"], reconnection: false });
    const main = mgr.socket("/", {});
    const mainAuthP = waitEvent(main, "auth");
    await new Promise((resolve, reject) => {
      main.once("connect", resolve);
      main.once("connect_error", reject);
    });
    const [mainAuth] = await mainAuthP;
    assert.deepEqual(mainAuth, {});

    const custom = mgr.socket("/custom", { auth: { role: "admin" } });
    const customAuthP = waitEvent(custom, "auth");
    await new Promise((resolve, reject) => {
      custom.once("connect", resolve);
      custom.once("connect_error", reject);
    });
    assert.equal(custom.io.engine.id, main.io.engine.id);
    const [customAuth] = await customAuthP;
    assert.deepEqual(customAuth, { role: "admin" });
    assert.notEqual(custom.id, main.id);

    // Disconnect /custom -> main stays connected and responsive
    custom.disconnect();
    const backP = waitEvent(main, "message-back");
    main.emit("message", "still-alive");
    assert.deepEqual(await backP, ["still-alive"]);
    main.disconnect();
    console.log("  [PASS] multi-namespace multiplexing + isolated namespace disconnect");
  }

  // 4. Unknown namespace -> connect_error "Invalid namespace"
  {
    const bad = ioc(BASE_URL + "/does-not-exist", {
      forceNew: true,
      transports: ["websocket"],
      reconnection: false,
    });
    const err = await new Promise((resolve) => {
      bad.once("connect_error", resolve);
    });
    assert.equal(err.message, "Invalid namespace");
    bad.close();
    console.log("  [PASS] unknown namespace returns CONNECT_ERROR");
  }
  }

  // 5. Rich server features (auth middleware + ConnectError.data, rooms, broadcast, EmitWithAck, DisconnectSockets)
  if (process.env.SKIP_FEATURES !== "1") {
    console.log("Running socket.io-client@4 feature interop tests against", FEATURES_URL);

    // 5a. Auth middleware rejection -> ConnectError with structured err.data
    {
      const rejected = ioc(FEATURES_URL, {
        forceNew: true,
        transports: ["websocket"],
        auth: { token: "bad" },
        reconnection: false,
      });
      const err = await new Promise((resolve) => rejected.once("connect_error", resolve));
      assert.equal(err.message, "Unauthorized");
      assert.deepEqual(err.data, { code: 401 });
      rejected.close();
      console.log("  [PASS] auth middleware ConnectError with structured err.data");
    }

    // 5b. Rooms, broadcast except self, dedup, EmitWithAck, SocketsJoin/Leave, server-initiated namespace disconnect
    {
      const c1 = await connect(FEATURES_URL, {
        forceNew: true,
        transports: ["websocket"],
        auth: { token: "good", name: "alice" },
      });
      const c2 = await connect(FEATURES_URL, {
        forceNew: true,
        transports: ["websocket"],
        auth: { token: "good", name: "bob" },
      });

      // Both join "team"; c1 broadcasts to "team" -> only c2 receives!
      c1.emit("join", "team");
      c2.emit("join", "team");
      await new Promise((r) => setTimeout(r, 30));

      let c1Got = false;
      c1.on("team-msg", () => { c1Got = true; });
      const c2MsgP = waitEvent(c2, "team-msg");
      c1.emit("broadcast-team", "hello-team");
      const [msg] = await c2MsgP;
      assert.equal(msg, "hello-team");
      assert.equal(c1Got, false);

      // Server EmitWithAck to "team" (both c1 and c2 reply)
      c1.on("server-ping", (word, cb) => cb("alice:" + word));
      c2.on("server-ping", (word, cb) => cb("bob:" + word));
      const ackP = new Promise((resolve) => {
        c1.once("broadcast-ack-result", (...a) => { console.log("  c1 raw:", JSON.stringify(a)); resolve(a); });
      });
      c1.emit("trigger-broadcast-ack", "yo");
      const [replies] = await ackP;
      assert.deepEqual([...replies].sort(), ["alice:yo", "bob:yo"]);

      // Server DisconnectSockets(false) sends DISCONNECT -> client gets "io server disconnect"
      // Disable auto-reconnect on disconnect for clean test completion
      c1.on("disconnect", () => c1.disconnect());
      c2.on("disconnect", () => c2.disconnect());
      const d1 = new Promise((r) => c1.once("disconnect", r));
      const d2 = new Promise((r) => c2.once("disconnect", r));
      c1.emit("kick-all", false);
      assert.equal(await d1, "io server disconnect");
      assert.equal(await d2, "io server disconnect");
      c1.close();
      c2.close();
      console.log("  [PASS] rooms + broadcast except self + EmitWithAck + DisconnectSockets(false)");
    }
  }

  // 6. Connection State Recovery with real socket.io-client@4 automatic reconnection
  if (process.env.SKIP_RECOVERY !== "1") {
    console.log("Running socket.io-client@4 Connection State Recovery interop tests against", RECOVERY_URL);
    const socket = ioc(RECOVERY_URL, {
      forceNew: true,
      transports: ["websocket"],
      reconnection: true,
      reconnectionDelay: 200,
      reconnectionDelayMax: 300,
    });

    const missed = [];
    socket.on("missed-1", (v) => missed.push(["missed-1", v]));
    socket.on("missed-2", (v) => missed.push(["missed-2", v]));

    await new Promise((resolve, reject) => {
      socket.once("connect", resolve);
      socket.once("connect_error", reject);
    });
    const origId = socket.id;
    assert.equal(socket.recovered, false);

    // Trigger recoverable transport drop + offline emissions -> client auto-reconnects and recovers!
    const reconnectedP = new Promise((resolve, reject) => {
      const t = setTimeout(() => reject(new Error("recovery reconnect timeout")), 5000);
      socket.once("disconnect", (reason) => {
        assert.equal(reason, "transport close");
      });
      socket.once("connect", () => {
        clearTimeout(t);
        resolve();
      });
    });
    socket.emit("drop-and-broadcast-offline");
    await reconnectedP;

    assert.equal(socket.id, origId, "recovered socket must retain original id");
    assert.equal(socket.recovered, true, "socket.recovered must be true");

    // Wait briefly for buffered missed events to flush
    await new Promise((r) => setTimeout(r, 50));
    assert.deepEqual(missed, [
      ["missed-1", "alpha"],
      ["missed-2", "beta"],
    ]);

    // Verify restored data & rooms on server
    const who = await new Promise((resolve) => {
      socket.emit("whoami", (user, sid, rooms) => resolve({ user, sid, rooms }));
    });
    assert.equal(who.user, "alice");
    assert.equal(who.sid, origId);
    assert.ok(who.rooms.includes("room-rec"));
    socket.disconnect();
    console.log("  [PASS] Connection State Recovery (socket.recovered===true, same id, missed events replayed, data & rooms restored)");
  }

  console.log("ALL socket.io-client@4 interop tests PASSED!");
}

run().catch((err) => {
  console.error("SOCKET.IO INTEROP FAILED:", err);
  process.exit(1);
});
