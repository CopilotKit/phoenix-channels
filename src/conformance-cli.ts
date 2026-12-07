#!/usr/bin/env node
import { main } from "./conformance/command.js";

// The official client keeps timers of its own, so the process is ended here.
main(process.argv.slice(2), (line) => process.stdout.write(`${line}\n`)).then(
  (code) => process.exit(code),
  (error: unknown) => {
    process.stderr.write(
      `${error instanceof Error ? (error.stack ?? error.message) : String(error)}\n`,
    );
    process.exit(2);
  },
);
