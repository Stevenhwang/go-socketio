import { createRequire } from "node:module";
import { describe, it, summary, assert, sleep, onceEvent } from "./tiny-test.mjs";

const require = createRequire(import.meta.url);
const eioMod = require("engine.io-client");
const eio = (uri, opts) => new eioMod.Socket(uri, opts);
eio.protocol = eioMod.protocol;
eio.transports = eioMod.transports;

const cfg = JSON.parse(process.argv[2]);

function eioConnect(url, opts = {}, timeoutMs = 5000) {
  return new Promise((resolve, reject) => {
    const sock = eio(url, { reconnection: false, timeout: timeoutMs, ...opts });
    const timer = setTimeout(() => {
      sock.close();
      reject(new Error(`connect timeout for ${url} opts=${JSON.stringify(opts)}`));
    }, timeoutMs);
    function onOpen() {
      clearTimeout(timer);
      sock.off("error", onErr);
      resolve(sock);
    }
    function onErr(err) {
      clearTimeout(timer);
      sock.off("open", onOpen);
      sock.close();
      reject(err instanceof Error ? err : new Error(String(err)));
    }
    sock.once("open", onOpen);
    sock.once("error", onErr);
  });
}

function sendAndReceive(sock, payload, timeoutMs = 5000) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      sock.off("message", onMsg);
      reject(new Error(`timeout waiting for echo of ${typeof payload}`));
    }, timeoutMs);
    function onMsg(data) {
      // Detach BEFORE resolve because @socket.io/component-emitter removes once() listeners after invoking them.
      sock.off("message", onMsg);
      clearTimeout(timer);
      resolve(data);
    }
    sock.once("message", onMsg);
    sock.send(payload);
  });
}

async function withSocket(url, opts, fn) {
  const sock = await eioConnect(url, opts);
  try {
    return await fn(sock);
  } finally {
    sock.close();
  }
}

await (async () => {
  // 1. Handshake & protocol properties
  await describe("Engine.IO official client: handshake & protocol", async () => {
    await it("polling handshake exposes EIO v4 open payload and stores Set-Cookie in cookieJar", async () => {
      await withSocket(cfg.echoUrl, { transports: ["polling"], withCredentials: true }, async (sock) => {
        assert.equal(eio.protocol, 4);
        assert.equal(Number(sock.transport.query.EIO), 4);
        assert.equal(typeof sock.id, "string");
        assert.ok(sock.id.length > 0);
        assert.equal(sock.transport.name, "polling");
        const cookies = sock._cookieJar ? Array.from(sock._cookieJar.cookies) : [];
        assert.ok(cookies.some(([name]) => name === "eio_interop"), `expected eio_interop cookie in jar, got ${JSON.stringify(cookies)}`);
      });
    });

    await it("direct websocket handshake opens cleanly", async () => {
      await withSocket(cfg.echoUrl, { transports: ["websocket"] }, async (sock) => {
        assert.equal(sock.transport.name, "websocket");
        assert.equal(typeof sock.id, "string");
        assert.ok(sock.id.length > 0);
      });
    });
  });

  // 2. Messaging over polling, websocket, base64, UTF-8, emoji, bursts
  await describe("Engine.IO official client: text, UTF-8, emoji & burst messaging", async () => {
    for (const transport of ["polling", "websocket"]) {
      await it(`echoes text, multibyte UTF-8, and emoji (${transport})`, async () => {
        await withSocket(cfg.echoUrl, { transports: [transport] }, async (sock) => {
          for (const msg of ["hello", "пойду спать всем спокойной ночи", "测试中文 🚀🔥", "a=b&c=d"]) {
            const got = await sendAndReceive(sock, msg);
            assert.equal(got, msg);
          }
        });
      });

      await it(`send(data, cb) callback fires (${transport})`, async () => {
        await withSocket(cfg.echoUrl, { transports: [transport] }, async (sock) => {
          const gotPromise = onceEvent(sock, "message");
          await new Promise((resolve) => sock.send("with-cb", resolve));
          const [got] = await gotPromise;
          assert.equal(got, "with-cb");
        });
      });

      await it(`delivers burst of 25 messages in strict order (${transport})`, async () => {
        await withSocket(cfg.echoUrl, { transports: [transport] }, async (sock) => {
          const received = [];
          const done = new Promise((resolve) => {
            sock.on("message", (m) => {
              received.push(m);
              if (received.length === 25) resolve();
            });
          });
          for (let i = 0; i < 25; i++) sock.send(`msg-${i}`);
          await done;
          assert.deepEqual(received, Array.from({ length: 25 }, (_, i) => `msg-${i}`));
        });
      });
    }
  });

  // 3. Binary payloads (ArrayBuffer/Buffer & forceBase64 & empty binary & large binary)
  await describe("Engine.IO official client: binary payloads", async () => {
    for (const transport of ["polling", "websocket"]) {
      await it(`echoes binary Uint8Array/Buffer accurately (${transport})`, async () => {
        await withSocket(cfg.echoUrl, { transports: [transport] }, async (sock) => {
          const input = Uint8Array.from([0, 1, 2, 127, 254, 255]);
          const got = await sendAndReceive(sock, input);
          assert.deepEqual(Buffer.from(got), Buffer.from(input));
        });
      });

      await it(`echoes binary with forceBase64: true (${transport})`, async () => {
        await withSocket(cfg.echoUrl, { transports: [transport], forceBase64: true }, async (sock) => {
          const input = Buffer.from([10, 20, 30, 40, 250]);
          const got = await sendAndReceive(sock, input);
          assert.deepEqual(Buffer.from(got), input);
        });
      });

      await it(`echoes mixed UTF-8 text and binary sequentially (${transport})`, async () => {
        await withSocket(cfg.echoUrl, { transports: [transport] }, async (sock) => {
          const b1 = Buffer.from([1, 2, 3, 4]);
          const b2 = Buffer.from([5, 6, 7, 8]);
          assert.equal(await sendAndReceive(sock, "привет"), "привет");
          assert.deepEqual(Buffer.from(await sendAndReceive(sock, b1)), b1);
          assert.deepEqual(Buffer.from(await sendAndReceive(sock, b2)), b2);
        });
      });
    }

    await it("echoes empty binary packet over websocket", async () => {
      await withSocket(cfg.echoUrl, { transports: ["websocket"] }, async (sock) => {
        const got = await sendAndReceive(sock, new Uint8Array(0));
        assert.equal(Buffer.from(got).length, 0);
      });
    });

    await it("echoes 200KB binary payload over websocket", async () => {
      await withSocket(cfg.echoUrl, { transports: ["websocket"] }, async (sock) => {
        const big = Buffer.alloc(200 * 1024);
        for (let i = 0; i < big.length; i++) big[i] = i & 0xff;
        const got = await sendAndReceive(sock, big);
        assert.deepEqual(Buffer.from(got), big);
      });
    });
  });

  // 4. Polling -> WebSocket upgrade, upgrade options, custom path, trailing slash, initial packet
  await describe("Engine.IO official client: transport upgrade & options", async () => {
    await it("automatically upgrades from polling to websocket and preserves messaging", async () => {
      await withSocket(cfg.echoUrl, { transports: ["polling", "websocket"] }, async (sock) => {
        assert.equal(sock.transport.name, "polling");
        await onceEvent(sock, "upgrade");
        assert.equal(sock.transport.name, "websocket");
        assert.equal(await sendAndReceive(sock, "after-upgrade"), "after-upgrade");
        const b = Buffer.from([9, 8, 7, 6]);
        assert.deepEqual(Buffer.from(await sendAndReceive(sock, b)), b);
      });
    });

    await it("stays on polling when upgrade: false", async () => {
      await withSocket(cfg.echoUrl, { transports: ["polling", "websocket"], upgrade: false }, async (sock) => {
        await sleep(150);
        assert.equal(sock.transport.name, "polling");
        assert.equal(await sendAndReceive(sock, "stay-polling"), "stay-polling");
      });
    });

    await it("stays on polling when server sets DisableUpgrades: true", async () => {
      await withSocket(cfg.noUpgradesUrl, { transports: ["polling", "websocket"] }, async (sock) => {
        await sleep(200);
        assert.equal(sock.transport.name, "polling");
        assert.equal(await sendAndReceive(sock, "no-upgrades"), "no-upgrades");
      });
    });

    await it("tryAllTransports connects to websocket-only server", async () => {
      await withSocket(
        cfg.allowPollingOnlyUrl,
        { transports: ["polling", "websocket"], tryAllTransports: true },
        async (sock) => {
          assert.equal(sock.transport.name, "websocket");
          assert.equal(await sendAndReceive(sock, "fallback-ws"), "fallback-ws");
        }
      );
    });

    await it("supports custom path, DisableTrailingSlash, and receives InitialPacket", async () => {
      const sock = eio(cfg.customOptsUrl, {
        path: cfg.customOptsPath,
        addTrailingSlash: false,
        transports: ["polling"],
        reconnection: false,
      });
      try {
        const [firstMsg] = await onceEvent(sock, "message");
        assert.equal(firstMsg, "welcome-initial-packet");
        assert.equal(await sendAndReceive(sock, "after-init"), "after-init");
      } finally {
        sock.close();
      }
    });

    await it("passes custom query parameters including '=' in value", async () => {
      await withSocket(
        cfg.echoUrl,
        { transports: ["polling"], query: { token: "abc=123", room: "lobby" } },
        async (sock) => {
          assert.equal(await sendAndReceive(sock, "query-ok"), "query-ok");
        }
      );
    });
  });

  // 5. Heartbeat stability across multiple pingInterval cycles
  await describe("Engine.IO official client: heartbeat", async () => {
    await it("stays connected across 4 ping/pong cycles (polling & websocket)", async () => {
      for (const transport of ["polling", "websocket"]) {
        await withSocket(cfg.echoUrl, { transports: [transport] }, async (sock) => {
          await sleep(750);
          assert.equal(sock.readyState, "open");
          assert.equal(await sendAndReceive(sock, `alive-${transport}`), `alive-${transport}`);
        });
      }
    });
  });

  // 6. Compression (HTTP gzip & WebSocket permessage-deflate)
  await describe("Engine.IO official client: compression", async () => {
    await it("echoes large payload over polling (HTTP gzip) and websocket (permessage-deflate)", async () => {
      await withSocket(cfg.compressedUrl, { transports: ["polling", "websocket"] }, async (sock) => {
        const largeText = "compressible-".repeat(500);
        assert.equal(await sendAndReceive(sock, largeText), largeText);
        await onceEvent(sock, "upgrade");
        assert.equal(sock.transport.name, "websocket");
        const largeWS = "ws-deflate-".repeat(500);
        assert.equal(await sendAndReceive(sock, largeWS), largeWS);
        assert.equal(await sendAndReceive(sock, "tiny"), "tiny");
      });
    });
  });

  // 7. Error paths, limits, rejections, unknown SID
  await describe("Engine.IO official client: errors & rejections", async () => {
    await it("emits TransportError(413) and 'transport error' when MaxHTTPBufferSize is exceeded (polling)", async () => {
      await withSocket(cfg.smallBufUrl, { transports: ["polling"] }, async (sock) => {
        const errPromise = onceEvent(sock, "error");
        const closePromise = onceEvent(sock, "close");
        sock.send("x".repeat(250));
        const [err] = await errPromise;
        assert.equal(err.type, "TransportError");
        assert.equal(err.description, 413);
        assert.equal(err.message, "xhr post error");
        const [reason, details] = await closePromise;
        assert.equal(reason, "transport error");
        assert.equal(details, err);
      });
    });

    await it("closes with RFC 6455 code 1009 (Message Too Big) when MaxHTTPBufferSize is exceeded (websocket)", async () => {
      await withSocket(cfg.smallBufUrl, { transports: ["websocket"] }, async (sock) => {
        const closePromise = onceEvent(sock, "close");
        sock.send("x".repeat(250));
        const [reason, details] = await closePromise;
        assert.equal(reason, "transport close");
        assert.equal(details.description, "websocket connection closed");
        assert.equal(details.context.code, 1009);
      });
    });

    await it("emits TransportError(403) when AllowRequest rejects connection", async () => {
      await assert.rejects(
        () => eioConnect(cfg.rejectAllowUrl, { transports: ["polling"] }),
        (err) => {
          assert.equal(err.type, "TransportError");
          assert.equal(err.description, 403);
          return true;
        }
      );
    });

    await it("emits TransportError(400) when engine middleware rejects connection", async () => {
      await assert.rejects(
        () => eioConnect(cfg.rejectMwUrl, { transports: ["polling"] }),
        (err) => {
          assert.equal(err.type, "TransportError");
          assert.equal(err.description, 400);
          return true;
        }
      );
    });

    await it("emits TransportError(400) when transport is not allowed by server", async () => {
      await assert.rejects(
        () => eioConnect(cfg.allowPollingOnlyUrl, { transports: ["polling"] }),
        (err) => {
          assert.equal(err.type, "TransportError");
          assert.equal(err.description, 400);
          return true;
        }
      );
    });
  });

  // 8. Server-initiated close & fresh reconnect
  await describe("Engine.IO official client: close & reconnect", async () => {
    await it("handles orderly server close and forceful server close", async () => {
      // Orderly close (polling)
      await withSocket(cfg.closeServerUrl, { transports: ["polling"] }, async (sock) => {
        const msgs = [];
        const closeP = onceEvent(sock, "close");
        sock.on("message", (m) => msgs.push(m));
        sock.send("cmd:close-orderly");
        await closeP;
        assert.ok(msgs.includes("goodbye-orderly"));
        assert.equal(sock.readyState, "closed");
      });
      // Orderly close (websocket)
      await withSocket(cfg.closeServerUrl, { transports: ["websocket"] }, async (sock) => {
        const msgs = [];
        const closeP = onceEvent(sock, "close");
        sock.on("message", (m) => msgs.push(m));
        sock.send("cmd:close-orderly");
        await closeP;
        assert.ok(msgs.includes("goodbye-orderly"));
        assert.equal(sock.readyState, "closed");
      });
      // Forceful close (websocket)
      await withSocket(cfg.closeServerUrl, { transports: ["websocket"] }, async (sock) => {
        const closeP = onceEvent(sock, "close");
        sock.send("cmd:close-force");
        await closeP;
        assert.equal(sock.readyState, "closed");
      });
    });

    await it("opens a fresh session cleanly after server closes previous session", async () => {
      const sock1 = await eioConnect(cfg.closeServerUrl, { transports: ["websocket"] });
      const firstId = sock1.id;
      const closeP = onceEvent(sock1, "close");
      sock1.send("cmd:close-force");
      await closeP;
      sock1.close();

      await withSocket(cfg.closeServerUrl, { transports: ["websocket"] }, async (sock2) => {
        assert.notEqual(sock2.id, firstId);
        assert.equal(await sendAndReceive(sock2, "reconnected-ok"), "reconnected-ok");
      });
    });
  });

  summary();
})();
