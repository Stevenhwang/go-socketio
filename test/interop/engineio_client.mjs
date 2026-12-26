import assert from "node:assert/strict";
import { Socket as EngineSocket } from "engine.io-client";

const BASE_URL = process.env.EIO_URL || "http://127.0.0.1:3000";

function connect(opts) {
  return new Promise((resolve, reject) => {
    const timeout = setTimeout(() => reject(new Error("connect timeout")), 5000);
    const socket = new EngineSocket(BASE_URL, opts);
    socket.once("open", () => {
      clearTimeout(timeout);
      resolve(socket);
    });
    socket.once("error", (err) => {
      clearTimeout(timeout);
      reject(err);
    });
  });
}

function sendAndEcho(socket, msg) {
  return new Promise((resolve, reject) => {
    const timeout = setTimeout(() => reject(new Error(`echo timeout for ${msg}`)), 3000);
    const handler = (data) => {
      clearTimeout(timeout);
      socket.off("message", handler);
      resolve(data);
    };
    socket.on("message", handler);
    socket.send(msg);
  });
}

async function closeSocket(socket) {
  await new Promise((resolve) => {
    if (socket.readyState === "closed") return resolve();
    socket.once("close", () => resolve());
    socket.close();
  });
}

async function run() {
  console.log("Running engine.io-client@6 interop tests against", BASE_URL);

  // 1. Default polling -> WebSocket upgrade
  {
    const socket = await connect({ transports: ["polling", "websocket"] });
    assert.equal(socket.readyState, "open");
    assert.equal(socket.transport.name, "polling");
    const echo1 = await sendAndEcho(socket, "hello-upgrade");
    assert.equal(echo1, "hello-upgrade");

    // Wait for automatic upgrade to websocket
    if (socket.transport.name !== "websocket") {
      await new Promise((resolve, reject) => {
        const t = setTimeout(() => reject(new Error("upgrade to websocket timed out")), 3000);
        socket.once("upgrade", () => {
          clearTimeout(t);
          resolve();
        });
      });
    }
    assert.equal(socket.transport.name, "websocket");
    const echo2 = await sendAndEcho(socket, "hello-on-ws");
    assert.equal(echo2, "hello-on-ws");
    const binEcho = await sendAndEcho(socket, new Uint8Array([10, 20, 30, 40]));
    assert.deepEqual(Array.from(binEcho), [10, 20, 30, 40]);
    await closeSocket(socket);
    console.log("  [PASS] polling -> websocket upgrade + text & binary");
  }

  // 2. Polling only (with forceBase64 binary)
  {
    const socket = await connect({ transports: ["polling"], forceBase64: true });
    assert.equal(socket.transport.name, "polling");
    const echo = await sendAndEcho(socket, "hello-polling");
    assert.equal(echo, "hello-polling");
    const binEcho = await sendAndEcho(socket, new Uint8Array([1, 2, 3, 4]));
    assert.deepEqual(Array.from(binEcho), [1, 2, 3, 4]);
    await closeSocket(socket);
    console.log("  [PASS] polling-only + forceBase64 binary");
  }

  // 3. Direct WebSocket only
  {
    const socket = await connect({ transports: ["websocket"] });
    assert.equal(socket.transport.name, "websocket");
    const echo = await sendAndEcho(socket, "hello-direct-ws");
    assert.equal(echo, "hello-direct-ws");
    const binEcho = await sendAndEcho(socket, new Uint8Array([5, 6, 7]));
    assert.deepEqual(Array.from(binEcho), [5, 6, 7]);
    await closeSocket(socket);
    console.log("  [PASS] direct websocket + text & binary");
  }

  // 4. Polling + forceBase64 across WS upgrade (preserves b64=1)
  {
    const socket = await connect({ transports: ["polling", "websocket"], forceBase64: true });
    if (socket.transport.name !== "websocket") {
      await new Promise((resolve, reject) => {
        const t = setTimeout(() => reject(new Error("b64 upgrade timed out")), 3000);
        socket.once("upgrade", () => {
          clearTimeout(t);
          resolve();
        });
      });
    }
    assert.equal(socket.transport.name, "websocket");
    const binEcho = await sendAndEcho(socket, new Uint8Array([9, 8, 7]));
    assert.deepEqual(Array.from(binEcho), [9, 8, 7]);
    await closeSocket(socket);
    console.log("  [PASS] forceBase64 preserved across polling -> websocket upgrade");
  }

  // 5. Custom path (/engine.io/ explicit) + custom query
  {
    const socket = await connect({
      path: "/engine.io/",
      transports: ["websocket"],
      query: { token: "xyz" },
      extraHeaders: { "X-Test": "1" },
    });
    const echo = await sendAndEcho(socket, "with-query");
    assert.equal(echo, "with-query");
    await closeSocket(socket);
    console.log("  [PASS] explicit path, query & extraHeaders");
  }

  console.log("ALL engine.io-client@6 interop tests PASSED!");
}

run().catch((err) => {
  console.error("INTEROP FAILED:", err);
  process.exit(1);
});
