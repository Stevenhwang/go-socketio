import { createRequire } from "node:module";
import { describe, it, summary, assert, sleep, onceEvent } from "./tiny-test.mjs";

const require = createRequire(import.meta.url);
const { io, Manager } = require("socket.io-client");
const { WebSocket } = require("ws");

const cfg = JSON.parse(process.argv[2]);

function connectSIO(url, nsp = "/", opts = {}, timeoutMs = 5000) {
  return new Promise((resolve, reject) => {
    const target = nsp === "/" ? url : `${url}${nsp}`;
    const socket = io(target, {
      reconnection: false,
      timeout: timeoutMs,
      forceNew: true,
      ...opts,
    });
    const timer = setTimeout(() => {
      socket.disconnect();
      reject(new Error(`socket.io connect timeout for ${target}`));
    }, timeoutMs);
    function onConnect() {
      clearTimeout(timer);
      socket.off("connect_error", onErr);
      resolve(socket);
    }
    function onErr(err) {
      clearTimeout(timer);
      socket.off("connect", onConnect);
      socket.disconnect();
      reject(err instanceof Error ? err : Object.assign(new Error(err?.message || String(err)), err));
    }
    socket.once("connect", onConnect);
    socket.once("connect_error", onErr);
  });
}

async function withSIO(url, nsp, opts, fn) {
  const socket = await connectSIO(url, nsp, opts);
  try {
    return await fn(socket);
  } finally {
    socket.disconnect();
  }
}

function emitAck(socket, ev, ...args) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`ack timeout on ${ev}`)), 4000);
    socket.emit(ev, ...args, (...res) => {
      clearTimeout(timer);
      resolve(res);
    });
  });
}

await (async () => {
  // 1. Transports, Handshake, Query, Auth, Multiplexing, Custom Path
  await describe("Socket.IO official client: transports, handshake, query, auth & multiplexing", async () => {
    await it("connects via polling-only, websocket-only, and polling->websocket auto-upgrade", async () => {
      // Polling only
      await withSIO(cfg.pollingOnlyUrl, "/", { transports: ["polling"] }, async (s) => {
        assert.ok(s.id && s.id.length > 0);
        assert.equal(s.io.engine.transport.name, "polling");
        const [id] = await emitAck(s, "getId");
        assert.equal(id, s.id);
      });
      // WebSocket only
      await withSIO(cfg.wsOnlyUrl, "/", { transports: ["websocket"] }, async (s) => {
        assert.ok(s.id && s.id.length > 0);
        assert.equal(s.io.engine.transport.name, "websocket");
        const [id] = await emitAck(s, "getId");
        assert.equal(id, s.id);
      });
      // Auto-upgrade polling -> websocket
      await withSIO(cfg.mainUrl, "/", { transports: ["polling", "websocket"] }, async (s) => {
        if (s.io.engine.transport.name !== "websocket") {
          await onceEvent(s.io.engine, "upgrade");
        }
        assert.equal(s.io.engine.transport.name, "websocket");
        const [id] = await emitAck(s, "getId");
        assert.equal(id, s.id);
      });
    });

    await it("supports custom path and addTrailingSlash: false", async () => {
      await withSIO(
        cfg.customPathUrl,
        "/",
        { path: cfg.customPath, addTrailingSlash: false, transports: ["websocket"] },
        async (s) => {
          const [id] = await emitAck(s, "getId");
          assert.equal(id, s.id);
          assert.equal(await emitAck(s, "echo", "custom-path-ok").then((r) => r[0]), "custom-path-ok");
        }
      );
    });

    await it("passes query params, custom headers, and auth object/function to Go handshake", async () => {
      await withSIO(
        cfg.mainUrl,
        "/",
        {
          transports: ["websocket"],
          query: { room: "alpha", expr: "a=b" },
          auth: { token: "secret-123", role: "tester" },
          extraHeaders: { "X-Custom": "interop-hdr" },
        },
        async (s) => {
          const [hs] = await emitAck(s, "getHandshake");
          assert.equal(hs.auth.token, "secret-123");
          assert.equal(hs.auth.role, "tester");
          assert.equal(hs.query.room, "alpha");
          assert.equal(hs.query.expr, "a=b");
          assert.equal(hs.headers["x-custom"], "interop-hdr");
        }
      );

      // Auth as callback function
      await withSIO(
        cfg.mainUrl,
        "/foo",
        { transports: ["websocket"], auth: (cb) => cb({ fnAuth: true, nsp: "foo" }) },
        async (s) => {
          const [hs] = await emitAck(s, "getHandshake");
          assert.equal(hs.auth.fnAuth, true);
          assert.equal(hs.auth.nsp, "foo");
        }
      );
    });

    await it("multiplexes multiple namespaces over ONE Engine.IO connection", async () => {
      const mgr = new Manager(cfg.mainUrl, { reconnection: false, transports: ["websocket"] });
      try {
        const sRoot = mgr.socket("/");
        const sFoo = mgr.socket("/foo");
        const sAdmin = mgr.socket("/admin");
        const pRoot = onceEvent(sRoot, "connect");
        const pFoo = onceEvent(sFoo, "connect");
        const pAdmin = onceEvent(sAdmin, "connect");
        sRoot.connect();
        sFoo.connect();
        sAdmin.connect();
        await Promise.all([pRoot, pFoo, pAdmin]);
        const engineId = sRoot.io.engine.id;
        assert.equal(sFoo.io.engine.id, engineId);
        assert.equal(sAdmin.io.engine.id, engineId);
        // Different Socket.IO IDs per namespace.
        assert.notEqual(sRoot.id, sFoo.id);
        assert.notEqual(sFoo.id, sAdmin.id);

        // Disconnect /foo -> / stays alive on the same Engine.IO connection!
        const rootDisc = [];
        sRoot.on("disconnect", (r) => rootDisc.push(r));
        sFoo.disconnect();
        await sleep(40);
        assert.equal(sRoot.connected, true);
        assert.equal(sRoot.io.engine.id, engineId);
        assert.deepEqual(rootDisc, []);
        assert.equal((await emitAck(sRoot, "echo", "still-connected"))[0], "still-connected");
        sAdmin.disconnect();
        sRoot.disconnect();
      } finally {
        mgr.disconnect();
      }
    });
  });

  // 2. Namespaces, Dynamic Namespaces, Middleware & ConnectError
  await describe("Socket.IO official client: namespaces, dynamic namespaces & middleware errors", async () => {
    await it("rejects unknown namespace with Invalid namespace connect_error", async () => {
      await assert.rejects(
        () => connectSIO(cfg.mainUrl, "/does-not-exist", { transports: ["websocket"] }),
        (err) => {
          assert.equal(err.message, "Invalid namespace");
          return true;
        }
      );
    });

    await it("handles ConnectError with structured .data on root and custom namespaces", async () => {
      // Root namespace middleware failure with structured error data.
      await assert.rejects(
        () => connectSIO(cfg.mainUrl, "/", { transports: ["websocket"], auth: { fail: true } }),
        (err) => {
          assert.equal(err.message, "Auth failed (main)");
          assert.deepEqual(err.data, { code: 401, details: "Invalid token" });
          return true;
        }
      );
      // Custom namespace middleware failure.
      await assert.rejects(
        () => connectSIO(cfg.mainUrl, "/no", { transports: ["websocket"] }),
        (err) => {
          assert.equal(err.message, "Auth failed (custom)");
          assert.deepEqual(err.data, { code: 403, details: "Forbidden" });
          return true;
        }
      );
    });

    await it("connects to dynamic namespaces (OfRegexp & OfFunc) and cleans up empty child namespace", async () => {
      // OfRegexp: /tenant/42
      const s1 = await connectSIO(cfg.mainUrl, "/tenant/42", { transports: ["websocket"] });
      const s2 = await connectSIO(cfg.mainUrl, "/tenant/42", { transports: ["websocket"] });
      try {
        const joined = onceEvent(s2, "tenant-msg");
        await emitAck(s1, "join", "t-room");
        await emitAck(s2, "join", "t-room");
        await emitAck(s1, "broadcastRoom", "t-room", "tenant-msg", "hello-tenant");
        assert.equal((await joined)[0], "hello-tenant");
      } finally {
        s1.disconnect();
        s2.disconnect();
      }
      // Allow CleanupEmptyChildNamespaces to remove /tenant/42, then reconnect freshly!
      await sleep(80);
      await withSIO(cfg.mainUrl, "/tenant/42", { transports: ["websocket"] }, async (s3) => {
        assert.equal((await emitAck(s3, "echo", "recreated-tenant"))[0], "recreated-tenant");
      });

      // OfFunc: /dyn/custom1
      await withSIO(cfg.mainUrl, "/dyn/custom1", { transports: ["websocket"] }, async (sd) => {
        assert.equal((await emitAck(sd, "echo", "dyn-ok"))[0], "dyn-ok");
      });
    });

    await it("emits connect_error when AllowRequest rejects handshake", async () => {
      await assert.rejects(
        () => connectSIO(cfg.rejectAllowUrl, "/", { transports: ["polling"] }),
        (err) => {
          assert.ok(err && err.message);
          return true;
        }
      );
    });
  });

  // 3. Events, Ordering, UTF-8, Date, Large JSON, Reserved Events & send()
  await describe("Socket.IO official client: events, ordering, UTF-8, large JSON & reserved events", async () => {
    for (const transport of ["polling", "websocket"]) {
      await it(`exchanges primitives, UTF-8, false/null, Date, and large JSON (${transport})`, async () => {
        await withSIO(cfg.mainUrl, "/", { transports: [transport] }, async (s) => {
          assert.equal((await emitAck(s, "echo", false))[0], false);
          assert.equal((await emitAck(s, "echo", null))[0], null);
          assert.equal((await emitAck(s, "echo", 0))[0], 0);
          assert.deepEqual((await emitAck(s, "echo", { a: 1, b: [true, false, "中文🚀"] }))[0], { a: 1, b: [true, false, "中文🚀"] });
          const iso = "2026-12-28T10:00:00.000Z";
          assert.equal((await emitAck(s, "echo", { d: iso }))[0].d, iso);

          // send() -> "message" event
          const msgP = onceEvent(s, "message");
          s.send("hello-via-send");
          assert.equal((await msgP)[0], "hello-via-send");

          // Large JSON (~100KB)
          const largeObj = { text: "hello-世界-".repeat(10000) };
          const [back] = await emitAck(s, "echo", largeObj);
          assert.equal(back.text, largeObj.text);
        });
      });
    }

    await it("delivers burst of 30 events in strict order", async () => {
      await withSIO(cfg.mainUrl, "/", { transports: ["websocket"] }, async (s) => {
        const items = [];
        const done = new Promise((resolve) => {
          s.on("burst-item", (idx) => {
            items.push(idx);
            if (items.length === 30) resolve();
          });
        });
        const [n] = await emitAck(s, "burst", 30);
        assert.equal(n, 30);
        await done;
        assert.deepEqual(items, Array.from({ length: 30 }, (_, i) => i));
      });
    });

    await it("throws on reserved event name (client side)", async () => {
      await withSIO(cfg.mainUrl, "/", { transports: ["websocket"] }, async (s) => {
        assert.throws(() => s.emit("connect"));
        assert.throws(() => s.emit("disconnect"));
      });
    });
  });

  // 4. Binary Payloads (Buffer, Uint8Array, mixed JSON+binary, empty, multiple, large, forceBase64)
  await describe("Socket.IO official client: binary payloads", async () => {
    for (const transport of ["polling", "websocket"]) {
      await it(`round-trips binary Buffer, empty binary, and mixed JSON+binary (${transport})`, async () => {
        await withSIO(cfg.mainUrl, "/", { transports: [transport] }, async (s) => {
          const buf = Buffer.from([0, 1, 2, 127, 254, 255]);
          const [back1] = await emitAck(s, "echoBinary", buf);
          assert.deepEqual(Buffer.from(back1), buf);

          const empty = Buffer.alloc(0);
          const [backEmpty] = await emitAck(s, "echoBinary", empty);
          assert.equal(Buffer.from(backEmpty).length, 0);

          const [mixed] = await emitAck(s, "echoBinary", {
            hello: "lol",
            message: Buffer.from([10, 20, 30]),
            nested: [Buffer.from([40, 50]), "end"],
          });
          assert.equal(mixed.hello, "lol");
          assert.deepEqual(Buffer.from(mixed.message), Buffer.from([10, 20, 30]));
          assert.deepEqual(Buffer.from(mixed.nested[0]), Buffer.from([40, 50]));
          assert.equal(mixed.nested[1], "end");
        });
      });
    }

    await it("round-trips binary with forceBase64: true and 200KB binary over WS", async () => {
      await withSIO(cfg.mainUrl, "/", { transports: ["websocket"], forceBase64: true }, async (s) => {
        const buf = Buffer.from([11, 22, 33, 44]);
        const [back] = await emitAck(s, "echoBinary", buf);
        assert.deepEqual(Buffer.from(back), buf);
      });
      await withSIO(cfg.mainUrl, "/", { transports: ["websocket"] }, async (s) => {
        const big = Buffer.alloc(200 * 1024);
        for (let i = 0; i < big.length; i++) big[i] = (i * 7) & 0xff;
        const [back] = await emitAck(s, "echoBinary", big);
        assert.deepEqual(Buffer.from(back), big);
      });
    });
  });

  // 5. Bidirectional Acknowledgements & Timeout
  await describe("Socket.IO official client: bidirectional ACKs & timeout", async () => {
    await it("client->Go ACK returns binary data cleanly", async () => {
      await withSIO(cfg.mainUrl, "/", { transports: ["websocket"] }, async (s) => {
        const [res] = await emitAck(s, "serverAckBinary", Buffer.from([1, 2, 3]));
        assert.deepEqual(Buffer.from(res), Buffer.from([...Buffer.from("echo:"), 1, 2, 3]));
      });
    });

    await it("Go->JS EmitWithAck receives JS callback reply (text & binary)", async () => {
      await withSIO(cfg.mainUrl, "/", { transports: ["websocket"] }, async (s) => {
        s.on("js-ack-req", (x, y, cb) => {
          cb({ sum: x + y, tag: "from-js" });
        });
        const [ans] = await emitAck(s, "askClientAck", 17, 25);
        assert.deepEqual(ans, { sum: 42, tag: "from-js" });

        s.on("js-bin-ack-req", (tag, cb) => {
          assert.equal(tag, "give-bytes");
          cb(Buffer.from([9, 8, 7, 6]));
        });
        const [binAns] = await emitAck(s, "askClientAckBinary");
        assert.deepEqual(Buffer.from(binAns), Buffer.from([9, 8, 7, 6]));
      });
    });

    await it("Go Broadcast EmitWithAck collects ACKs from multiple official JS clients", async () => {
      const s1 = await connectSIO(cfg.mainUrl, "/", { transports: ["websocket"] });
      const s2 = await connectSIO(cfg.mainUrl, "/", { transports: ["websocket"] });
      try {
        await emitAck(s1, "join", "ack-room");
        await emitAck(s2, "join", "ack-room");
        s1.on("ask-team", (v, cb) => cb(`s1:${v}`));
        s2.on("ask-team", (v, cb) => cb(`s2:${v}`));
        const [resps] = await emitAck(s1, "broadcastWithAck", "ack-room", "ask-team", "go");
        assert.ok(Array.isArray(resps));
        assert.equal(resps.length, 2);
        assert.deepEqual([...resps].sort(), ["s1:go", "s2:go"]);
      } finally {
        s1.disconnect();
        s2.disconnect();
      }
    });

    await it("socket.timeout(ms).emit times out when Go server does not ack or acks too late", async () => {
      await withSIO(cfg.mainUrl, "/", { transports: ["websocket"] }, async (s) => {
        // Silent server -> operation has timed out Error
        await new Promise((resolve, reject) => {
          s.timeout(100).emit("silent", (err) => {
            try {
              assert.ok(err instanceof Error, "expected Error on timeout");
              assert.equal(err.message, "operation has timed out");
              resolve();
            } catch (e) {
              reject(e);
            }
          });
        });
        // Slow server (200ms) with short timeout (80ms) -> operation has timed out Error
        await new Promise((resolve, reject) => {
          s.timeout(80).emit("slowAck", "hi", (err) => {
            try {
              assert.ok(err instanceof Error);
              assert.equal(err.message, "operation has timed out");
              resolve();
            } catch (e) {
              reject(e);
            }
          });
        });
        // Slow server (200ms) with generous timeout (1000ms) -> succeeds!
        await new Promise((resolve, reject) => {
          s.timeout(1000).emit("slowAck", "ok-val", (err, val) => {
            try {
              assert.equal(err, null);
              assert.equal(val, "ok-val");
              resolve();
            } catch (e) {
              reject(e);
            }
          });
        });
      });
    });
  });

  // 6. Rooms, Broadcasting, Volatile, Compression & Utility Methods
  await describe("Socket.IO official client: rooms, broadcast, volatile, compression & utilities", async () => {
    await it("supports rooms, broadcast, except, socketsJoin/Leave, FetchSockets, RemoteSocket", async () => {
      const s1 = await connectSIO(cfg.mainUrl, "/", { transports: ["websocket"] });
      const s2 = await connectSIO(cfg.mainUrl, "/", { transports: ["websocket"] });
      const s3 = await connectSIO(cfg.mainUrl, "/", { transports: ["websocket"] });
      try {
        await emitAck(s1, "join", "r1");
        await emitAck(s2, "join", "r1");
        await emitAck(s2, "join", "r2");
        await emitAck(s3, "join", "r2");

        const got = { s1: [], s2: [], s3: [] };
        s1.on("ev", (v) => got.s1.push(v));
        s2.on("ev", (v) => got.s2.push(v));
        s3.on("ev", (v) => got.s3.push(v));

        // Server-side To("r1").Except("r2") -> ONLY s1 receives it!
        await emitAck(s3, "serverBroadcastRoomExcept", "r1", "r2", "ev", "only-s1");
        await sleep(50);
        assert.deepEqual(got, { s1: ["only-s1"], s2: [], s3: [] });

        // Socket-side To("r2") from s3 -> ONLY s2 receives it (excludes sender s3)!
        await emitAck(s3, "broadcastRoom", "r2", "ev", "from-s3-to-r2");
        await sleep(50);
        assert.deepEqual(got, { s1: ["only-s1"], s2: ["from-s3-to-r2"], s3: [] });

        // Broadcast to others -> s2 and s3 receive, NOT s1!
        await emitAck(s1, "broadcastOther", "ev", "from-s1");
        await sleep(50);
        assert.deepEqual(got.s1, ["only-s1"]);
        assert.deepEqual(got.s2, ["from-s3-to-r2", "from-s1"]);
        assert.deepEqual(got.s3, ["from-s1"]);

        // Utility methods: SocketsLeave, SocketsJoin (single & all), FetchSockets, RemoteSocket.Emit, RemoteSocket.Disconnect
        await emitAck(s1, "serverLeaveMe", "r1");
        await emitAck(s1, "serverJoinAll", "r3-s1");
        const [idsR3S1] = await emitAck(s1, "serverFetchCount", "r3-s1");
        assert.equal(idsR3S1.length, 1);
        assert.equal(idsR3S1[0], s1.id);

        await emitAck(s1, "serverJoinAllToRoom", "r3");
        const [idsR3] = await emitAck(s1, "serverFetchCount", "r3");
        assert.equal(idsR3.length, 3);

        const remoteP = onceEvent(s2, "direct-remote");
        await emitAck(s1, "serverRemoteEmit", s2.id, "direct-remote", "hello-remote");
        assert.equal((await remoteP)[0], "hello-remote");

        const s3Disc = onceEvent(s3, "disconnect");
        await emitAck(s1, "serverRemoteDisconnect", s3.id);
        const [reason] = await s3Disc;
        assert.equal(reason, "io server disconnect");
      } finally {
        s1.disconnect();
        s2.disconnect();
        s3.disconnect();
      }
    });

    await it("handles volatile and compress(false) broadcasts cleanly", async () => {
      const s1 = await connectSIO(cfg.mainUrl, "/", { transports: ["websocket"] });
      const s2 = await connectSIO(cfg.mainUrl, "/", { transports: ["websocket"] });
      try {
        await emitAck(s1, "join", "vol-room");
        await emitAck(s2, "join", "vol-room");
        const got1 = [];
        const got2 = [];
        s1.on("vol-ev", (v) => got1.push(v));
        s2.on("vol-ev", (v) => got2.push(v));
        await emitAck(s1, "broadcastVolatile", "vol-room", "vol-ev", "v1");
        await emitAck(s1, "broadcastCompressFalse", "vol-room", "vol-ev", "v2");
        await sleep(50);
        // Socket-initiated s1.To("vol-room") excludes s1, delivers to s2.
        assert.deepEqual(got1, []);
        assert.deepEqual(got2, ["v1", "v2"]);
      } finally {
        s1.disconnect();
        s2.disconnect();
      }
    });

    await it("handles large messages with compression enabled (polling + websocket)", async () => {
      await withSIO(cfg.compressedUrl, "/", { transports: ["polling", "websocket"] }, async (s) => {
        if (s.io.engine.transport.name !== "websocket") {
          await onceEvent(s.io.engine, "upgrade");
        }
        const big = "compressible-payload-".repeat(400);
        const [back] = await emitAck(s, "echo", big);
        assert.equal(back, big);
        const [back2] = await emitAck(s, "echo", "tiny");
        assert.equal(back2, "tiny");
      });
    });
  });

  // 7. Disconnection, Auto-Reconnect, Connection State Recovery (CSR) & Protocol Edge Cases
  await describe("Socket.IO official client: disconnect, reconnect, CSR & protocol edge cases", async () => {
    await it("handles server disconnect(false) (manual reconnect) and auto-reconnects on transport close", async () => {
      const s = await connectSIO(cfg.mainUrl, "/", {
        transports: ["websocket"],
        reconnection: true,
        reconnectionDelay: 50,
        reconnectionDelayMax: 100,
      });
      try {
        const oldId = s.id;
        // Server sends Socket.IO DISCONNECT packet -> official client emits "io server disconnect" and does NOT auto-reconnect.
        const discP = onceEvent(s, "disconnect");
        await emitAck(s, "disconnectServer", false);
        const [reason] = await discP;
        assert.equal(reason, "io server disconnect");
        assert.equal(s.active, false);

        // Manual reconnect via s.connect() succeeds with a new socket.id.
        const manualP = onceEvent(s, "connect");
        s.connect();
        await manualP;
        assert.equal(s.connected, true);
        const secondId = s.id;
        assert.notEqual(secondId, oldId);

        // Server closes underlying transport -> official client AUTOMATICALLY reconnects with a new socket.id!
        const autoP = onceEvent(s, "connect");
        await emitAck(s, "serverCloseTransport");
        await autoP;
        assert.equal(s.connected, true);
        assert.notEqual(s.id, secondId);
      } finally {
        s.disconnect();
      }
    });

    await it("Connection State Recovery (default SkipMiddlewares=true): restores sid, rooms, data & missed packets (text + binary)", async () => {
      const s = await connectSIO(cfg.csrDefaultUrl, "/", {
        transports: ["websocket"],
        reconnection: true,
        reconnectionDelay: 80,
        reconnectionDelayMax: 120,
      });
      try {
        assert.equal(s.recovered, false);
        const origId = s.id;
        const [rooms] = await emitAck(s, "join", "vip");
        assert.ok(rooms.includes("vip"));
        // Receive initial packet so official client records _lastOffset!
        const initP = onceEvent(s, "init-ready");
        await emitAck(s, "initOffset");
        await initP;

        const missedEvents = [];
        const missedBins = [];
        let reconnectTrigger;

        s.on("missed-vip", (v) => missedEvents.push(v));
        s.on("missed-other", (v) => missedEvents.push("BAD:" + v));
        s.on("missed-bin", (b) => missedBins.push(Buffer.from(b)));

        const recoveredPromise = new Promise((resolve, reject) => {
          const t = setTimeout(() => reject(new Error("timeout waiting for recovered connect")), 4000);
          s.on("disconnect", (reason) => {
            if (!reconnectTrigger) {
              reconnectTrigger = true;
              // While client is offline, emit to vip, other, and binary vip from Go server!
              Promise.all([
                fetch(`${cfg.csrDefaultUrl}/trigger?type=vip`),
                fetch(`${cfg.csrDefaultUrl}/trigger?type=other`),
                fetch(`${cfg.csrDefaultUrl}/trigger?type=bin`),
              ]).catch(reject);
            }
          });
          s.on("connect", () => {
            if (s.recovered) {
              clearTimeout(t);
              resolve();
            }
          });
        });

        // Close underlying transport recoverably (transport close, NOT io server disconnect!).
        await emitAck(s, "dropRecoverable");
        await recoveredPromise;
        await sleep(50);

        assert.equal(s.recovered, true);
        assert.equal(s.id, origId);
        assert.deepEqual(missedEvents, ["hello-missed-vip"]);
        assert.equal(missedBins.length, 1);
        assert.deepEqual(missedBins[0], Buffer.from([0xaa, 0xbb, 0xcc]));

        const [info] = await emitAck(s, "getServerInfo");
        assert.equal(info.id, origId);
        assert.ok(info.rooms.includes("vip"));
        assert.equal(info.data.tag, "persisted-tag");
        assert.deepEqual(Buffer.from(info.data.bin), Buffer.from([1, 2, 3]));
      } finally {
        s.disconnect();
      }
    });

    await it("Connection State Recovery (SkipMiddlewares=false): runs middleware on recovery", async () => {
      const s = await connectSIO(cfg.csrRunMwUrl, "/", {
        transports: ["websocket"],
        reconnection: true,
        reconnectionDelay: 80,
        reconnectionDelayMax: 120,
      });
      try {
        const mwBefore = Number(await (await fetch(`${cfg.csrRunMwUrl}/mw-count`)).text());
        assert.equal(mwBefore, 1);
        await emitAck(s, "join", "vip");
        const initP = onceEvent(s, "init-ready");
        await emitAck(s, "initOffset");
        await initP;

        const recoveredP = new Promise((resolve, reject) => {
          const t = setTimeout(() => reject(new Error("timeout waiting for CSR with MW")), 4000);
          let triggered = false;
          s.on("disconnect", () => {
            if (!triggered) {
              triggered = true;
              fetch(`${cfg.csrRunMwUrl}/trigger`).catch(reject);
            }
          });
          s.on("connect", () => {
            if (s.recovered) {
              clearTimeout(t);
              resolve();
            }
          });
        });
        await emitAck(s, "dropRecoverable");
        await recoveredP;
        const mwAfter = Number(await (await fetch(`${cfg.csrRunMwUrl}/mw-count`)).text());
        assert.equal(mwAfter, 2, "expected middleware to run again when SkipMiddlewares=false");
      } finally {
        s.disconnect();
      }
    });

    await it("handles decoding exception and oversized payload without crashing server", async () => {
      // 1. Oversized payload over WS -> client disconnects with 1009, server stays healthy.
      await withSIO(cfg.protocolCheckUrl, "/", { transports: ["websocket"] }, async (s) => {
        const discP = onceEvent(s, "disconnect");
        s.emit("echo", "z".repeat(400));
        await discP;
      });
      // Server must still accept healthy connections!
      await withSIO(cfg.protocolCheckUrl, "/", { transports: ["websocket"] }, async (s2) => {
        assert.equal((await emitAck(s2, "echo", "healthy"))[0], "healthy");
      });

      // 2. Malformed Socket.IO frame sent directly over WS -> server closes transport cleanly.
      const wsUrl = cfg.protocolCheckUrl.replace("http://", "ws://") + "/socket.io/?EIO=4&transport=websocket";
      await new Promise((resolve, reject) => {
        const ws = new WebSocket(wsUrl);
        let step = 0;
        const timer = setTimeout(() => { ws.close(); reject(new Error("ws malformed test timeout")); }, 3000);
        ws.on("message", (d) => {
          const msg = d.toString();
          if (step === 0 && msg.startsWith("0{")) {
            step = 1;
            ws.send("40");
          } else if (step === 1 && msg.startsWith("40{")) {
            step = 2;
            ws.send("42{}"); // invalid Socket.IO EVENT payload (not an array)
          }
        });
        ws.on("close", () => { clearTimeout(timer); resolve(); });
        ws.on("error", () => { clearTimeout(timer); resolve(); });
      });
    });
  });

  // 8. Integration with standard Go net/http (http.ServeMux, REST API, StripPrefix, Bind(eio), middleware)
  await describe("Socket.IO official client: net/http ServeMux, REST API, StripPrefix & Bind(eio)", async () => {
    await it("shares one http.Server with REST /healthz, /api/notify, HTTP middleware, /socket.io (with & without trailing slash), StripPrefix /ws, and Bind(eio) /bound", async () => {
      // 1. REST endpoint works on the same port.
      const healthResp = await fetch(`${cfg.netHttpUrl}/healthz`);
      assert.equal(healthResp.status, 200);
      assert.equal(await healthResp.text(), "ok");

      // 2. Connect official socket.io-client WITHOUT trailing slash (/socket.io) AND WITH trailing slash (/socket.io/).
      const sNoSlash = await connectSIO(cfg.netHttpUrl, "/", { path: "/socket.io", addTrailingSlash: false, transports: ["websocket"] });
      const sWithSlash = await connectSIO(cfg.netHttpUrl, "/", { path: "/socket.io/", transports: ["websocket"] });
      try {
        const [info1] = await emitAck(sNoSlash, "join", "lobby");
        assert.equal(info1.user, "http-middleware-user");
        assert.ok(info1.rooms.includes("lobby"));

        const [info2] = await emitAck(sWithSlash, "join", "lobby");
        assert.equal(info2.user, "http-middleware-user");
        assert.ok(info2.rooms.includes("lobby"));

        // REST POST /api/notify broadcasts into room "lobby" -> both official JS clients receive it!
        const alert1P = onceEvent(sNoSlash, "alert");
        const alert2P = onceEvent(sWithSlash, "alert");
        const notifyResp = await fetch(`${cfg.netHttpUrl}/api/notify?room=lobby`, { method: "POST" });
        assert.equal(notifyResp.status, 202);
        assert.equal((await alert1P)[0], "from-rest");
        assert.equal((await alert2P)[0], "from-rest");
      } finally {
        sNoSlash.disconnect();
        sWithSlash.disconnect();
      }

      // 3. Mounted under a sub-prefix via http.StripPrefix("/ws", sio) -> { path: "/ws/socket.io" }.
      await withSIO(cfg.netHttpUrl, "/", { path: "/ws/socket.io", transports: ["websocket"] }, async (sWs) => {
        const [info] = await emitAck(sWs, "join", "ws-room");
        assert.equal(info.user, "http-middleware-user");
        const alertP = onceEvent(sWs, "alert");
        const notifyResp = await fetch(`${cfg.netHttpUrl}/api/notify?room=ws-room`, { method: "POST" });
        assert.equal(notifyResp.status, 202);
        assert.equal((await alertP)[0], "from-rest");
      });

      // 3b. Mounted via http.StripPrefix("/stripped", sioIgnorePath) with IgnorePath: true -> { path: "/stripped/socket.io" }.
      await withSIO(cfg.netHttpUrl, "/", { path: "/stripped/socket.io", transports: ["websocket"] }, async (sStrip) => {
        const [tag, payload] = await emitAck(sStrip, "ping-strip", "js-client");
        assert.equal(tag, "ignored-path-ok");
        assert.equal(payload, "js-client");
      });

      // 4. Explicit sio.Bind(eio) mounted directly on http.ServeMux at "/bound".
      await withSIO(cfg.netHttpUrl, "/", { path: "/bound", transports: ["websocket"] }, async (sBound) => {
        const [who] = await emitAck(sBound, "whoami");
        assert.equal(who, "bound-eio");
      });
    });
  });

  summary();
})();
