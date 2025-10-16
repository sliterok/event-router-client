import { build } from "esbuild";
import { createRequire } from "module";

const require = createRequire(import.meta.url);
const pkg = require("../package.json");

const external = [
  ...Object.keys(pkg.dependencies || {}),
  ...Object.keys(pkg.peerDependencies || {})
];

const common = {
  entryPoints: ["src/index.ts"],
  bundle: true,
  platform: "node",
  target: "node22",
  sourcemap: false,
  minify: false,
  packages: "external", // keep bare imports external
  external
};

await build({ ...common, format: "esm", outfile: "dist/index.mjs" });
await build({ ...common, format: "cjs", outfile: "dist/index.cjs" });
console.log("Built ESM and CJS to dist/");
