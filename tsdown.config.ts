import { defineConfig } from "tsdown";
export default defineConfig({
  entry: ["src/index.ts", "src/testing.ts", "src/conformance.ts", "src/conformance-cli.ts"],
  format: ["esm", "cjs"],
  dts: true,
  sourcemap: true,
  target: "es2022",
  clean: true,
  unbundle: true,
});
