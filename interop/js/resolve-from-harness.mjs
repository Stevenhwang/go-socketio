import { registerHooks, isBuiltin, createRequire } from "node:module";
import { pathToFileURL } from "node:url";
import path from "node:path";

const harnessModulesDir = path.resolve(
  path.dirname(new URL(import.meta.url).pathname),
  "../js/node_modules"
);
const harnessPkgURL = pathToFileURL(path.join(harnessModulesDir, "_pkg.json")).href;
const req = createRequire(harnessPkgURL);

// Precompute resolved URLs BEFORE installing registerHooks so the hook never recurses.
const resolvedMap = new Map();
for (const pkg of ["chai", "chai-string", "node-fetch", "ws"]) {
  try {
    const resolved = req.resolve(pkg);
    if (pkg === "ws") {
      resolvedMap.set(pkg, pathToFileURL(path.join(harnessModulesDir, "ws", "wrapper.mjs")).href);
    } else {
      resolvedMap.set(pkg, pathToFileURL(resolved).href);
    }
  } catch {
    // ignore
  }
}

registerHooks({
  resolve(specifier, context, nextResolve) {
    if (isBuiltin(specifier)) {
      return nextResolve(specifier, context);
    }
    if (resolvedMap.has(specifier)) {
      return { url: resolvedMap.get(specifier), shortCircuit: true };
    }
    return nextResolve(specifier, context);
  },
});
