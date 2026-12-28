import path from "node:path";
import { pathToFileURL } from "node:url";
import Mocha from "mocha";

const suiteFile = process.argv[2];
if (!suiteFile) {
  console.error("Usage: node --import resolve-from-harness.mjs run-official-suite.mjs <path-to-test-suite.js>");
  process.exit(2);
}

const absSuite = path.resolve(suiteFile);
const mocha = new Mocha({
  timeout: 10000,
  color: false,
});

mocha.addFile(pathToFileURL(absSuite).href);
await mocha.loadFilesAsync();

mocha.run((failures) => {
  process.exitCode = failures > 0 ? 1 : 0;
});
