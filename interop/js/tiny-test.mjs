import assert from "node:assert/strict";

let passed = 0;
let failed = 0;
const failures = [];
let currentSuite = "";

export async function describe(name, fn) {
  currentSuite = name;
  console.log(`\n[${name}]`);
  await fn();
}

export async function it(name, fn, timeoutMs = 8000) {
  const fullName = currentSuite ? `${currentSuite} > ${name}` : name;
  try {
    await Promise.race([
      Promise.resolve().then(() => fn()),
      new Promise((_, reject) =>
        setTimeout(() => reject(new Error(`test timed out after ${timeoutMs}ms`)), timeoutMs)
      ),
    ]);
    passed++;
    console.log(`  PASS: ${name}`);
  } catch (err) {
    failed++;
    failures.push({ name: fullName, err });
    console.error(`  FAIL: ${name}\n    ${err && err.stack ? err.stack : err}`);
  }
}

export function summary() {
  console.log(`\nSummary: ${passed} passed, ${failed} failed`);
  setTimeout(() => process.exit(failed > 0 ? 1 : 0), 50).unref();
}

export { assert };
export const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
export function waitEvent(emitter, event, timeoutMs = 5000) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      emitter.off(event, onEvent);
      emitter.off("connect_error", onErr);
      reject(new Error(`timeout waiting for event "${event}" after ${timeoutMs}ms`));
    }, timeoutMs);
    function onEvent(...args) {
      clearTimeout(timer);
      emitter.off("connect_error", onErr);
      resolve(args);
    }
    function onErr(err) {
      clearTimeout(timer);
      emitter.off(event, onEvent);
      reject(err instanceof Error ? err : new Error(err?.message || String(err)));
    }
    emitter.once(event, onEvent);
    emitter.once("connect_error", onErr);
  });
}

export function onceEvent(emitter, event, timeoutMs = 5000) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      emitter.off(event, onEvent);
      reject(new Error(`timeout waiting for "${event}" after ${timeoutMs}ms`));
    }, timeoutMs);
    function onEvent(...args) {
      clearTimeout(timer);
      resolve(args);
    }
    emitter.once(event, onEvent);
  });
}
