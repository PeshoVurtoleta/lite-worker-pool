// test/torture/splice.mjs
//
// Count-checked text splices, used to build deliberately broken copies of a
// source file (SPEC C-20). Every anchor must match EXACTLY ONCE: 0 or 2 matches
// throws, so a variant whose anchor has drifted is a failure, never a skip.

import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

const PEER = "@zakkster/lite-worker";
const PEER_IMPORT = /from\s+(["'])@zakkster\/lite-worker\1/g;

// edits: [[anchor, replacement], ...], applied in order. An anchor is a literal
// string, or a RegExp for text whose indentation is not fixed. The replacement
// is always literal.
export function splice(sourceFile, edits) {
  let text = readFileSync(sourceFile, "utf8");
  for (const [anchor, replacement] of edits) {
    let parts;
    if (anchor instanceof RegExp) {
      const flags = anchor.flags.includes("g") ? anchor.flags : anchor.flags + "g";
      const all = new RegExp(anchor.source, flags);
      parts = [];
      let from = 0;
      for (const m of text.matchAll(all)) {
        parts.push(text.slice(from, m.index));
        from = m.index + m[0].length;
      }
      parts.push(text.slice(from));
    } else {
      parts = text.split(anchor);
    }
    const count = parts.length - 1;
    if (count !== 1) {
      throw new Error("splice: anchor " + JSON.stringify(String(anchor)) + " matched " + count +
        " times in " + sourceFile + " (exactly 1 required)");
    }
    text = parts[0] + replacement + parts[1];
  }
  // The copy lives outside the package, so the bare peer name would not resolve.
  text = text.replace(PEER_IMPORT, () => "from " + JSON.stringify(import.meta.resolve(PEER)));
  const dir = mkdtempSync(join(tmpdir(), "lwp-splice-"));
  const path = join(dir, "spliced.mjs");
  writeFileSync(path, text);
  return { path, cleanup: () => rmSync(dir, { recursive: true, force: true }) };
}
