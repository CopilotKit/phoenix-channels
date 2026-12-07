import { readdirSync, readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";

const root = resolve(dirname(fileURLToPath(import.meta.url)), "../..");

interface ConditionalEntry {
  types?: string;
  default?: string;
}
interface Manifest {
  name?: string;
  license?: string;
  private?: boolean;
  homepage?: string;
  repository?: { type?: string; url?: string };
  bugs?: { url?: string };
  publishConfig?: Record<string, unknown>;
  sideEffects?: boolean;
  version?: string;
  engines?: Record<string, string>;
  dependencies?: Record<string, string>;
  devDependencies?: Record<string, string>;
  exports?: Record<string, { import?: ConditionalEntry; require?: ConditionalEntry }>;
  bin?: Record<string, string>;
  files?: string[];
  scripts?: Record<string, string>;
}

function readManifest(): Manifest {
  const parsed: unknown = JSON.parse(readFileSync(resolve(root, "package.json"), "utf8"));
  if (typeof parsed !== "object" || parsed === null)
    throw new Error("package.json is not an object");
  return parsed;
}

describe("the shape of the package", () => {
  const manifest = readManifest();

  it("has the name, the licence and the published state", () => {
    expect(manifest.name).toBe("@copilotkit/phoenix-channels");
    expect(manifest.license).toBe("MIT");
    expect(manifest.private).toBeUndefined();
    expect(manifest.version).toBe("0.1.0");
    expect(manifest.engines?.node).toBe(">=22");
  });

  it("publishes in public, from the public repository, with no side effects on import", () => {
    const repo = "https://github.com/CopilotKit/phoenix-channels";
    expect(manifest.publishConfig).toEqual({ access: "public" });
    expect(manifest.repository).toEqual({ type: "git", url: `git+${repo}.git` });
    expect(manifest.homepage).toBe(`${repo}#readme`);
    expect(manifest.bugs).toEqual({ url: `${repo}/issues` });
    expect(manifest.sideEffects).toBe(false);
  });

  it("depends on the official client and the websocket module, and on nothing else", () => {
    expect(Object.keys(manifest.dependencies ?? {})).toEqual(["phoenix", "ws"]);
    expect(manifest.dependencies?.ws).toBe("8.23.1");
    expect(manifest.dependencies?.phoenix).toBe("1.8.17");
    expect(Object.keys(manifest.devDependencies ?? {})).not.toContain("ws");
  });

  it("has the three entry points, each for import and for require, each with types", () => {
    const entries = manifest.exports ?? {};
    expect(Object.keys(entries)).toEqual([".", "./testing", "./conformance"]);
    for (const [name, entry] of Object.entries(entries)) {
      for (const condition of ["import", "require"] as const) {
        const target = entry[condition];
        expect(target?.types, `${name} ${condition} types`).toMatch(/^\.\/dist\/.+\.d\.c?ts$/);
        expect(target?.default, `${name} ${condition} default`).toMatch(/^\.\/dist\/.+\.c?js$/);
      }
    }
  });

  it("has the one command and ships only the build", () => {
    // No "./" before the path: npm publish drops a bin entry written that way.
    expect(manifest.bin).toEqual({ "phoenix-channels-conformance": "dist/conformance-cli.js" });
    expect(manifest.files).toEqual(["dist"]);
  });

  it("has the scripts of the quality gates", () => {
    for (const script of ["build", "test", "typecheck", "lint", "format:check", "test:exports"]) {
      expect(manifest.scripts?.[script], script).toBeTypeOf("string");
    }
  });

  it("has the MIT licence text with the copyright line", () => {
    const licence = readFileSync(resolve(root, "LICENSE"), "utf8");
    expect(licence.startsWith("MIT License")).toBe(true);
    expect(licence).toContain("Copyright (c) 2026 CopilotKit");
  });

  it("exports the echo topic from the testing entry point", async () => {
    const testing: Record<string, unknown> = await import("../testing.js");
    expect(typeof testing.echoRoute).toBe("function");
  });

  it("imports the two libraries only where they may be imported", () => {
    const sources = readdirSync(resolve(root, "src"), { recursive: true, encoding: "utf8" })
      .filter((path) => path.endsWith(".ts") && !path.startsWith("__tests__"))
      .map((path) => path.split("\\").join("/"))
      .sort();
    const importing = (library: string): string[] =>
      sources
        .filter((path) =>
          new RegExp(`from "${library}"`).test(readFileSync(resolve(root, "src", path), "utf8")),
        )
        .map((path) => `src/${path}`);
    expect(importing("ws")).toEqual(["src/server/server.ts"]);
    expect(importing("phoenix")).toEqual([
      "src/conformance/official-client.ts",
      "src/server/wire.ts",
    ]);
    for (const path of ["src/server/types.ts", "src/index.ts"]) {
      const text = readFileSync(resolve(root, path), "utf8");
      expect(text, path).not.toMatch(/from "(ws|phoenix)"/);
    }
  });
});
