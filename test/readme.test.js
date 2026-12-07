// The README's example request and its Python verifier are code that receivers copy: run them.
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { spawnSync } from "node:child_process";
import { sign, verify } from "../src/sign.js";

const readme = readFileSync(new URL("../README.md", import.meta.url), "utf8");
const block = (lang) => readme.match(new RegExp("```" + lang + "\\n([\\s\\S]*?)```"))[1];

// Runs the README's Python verifier on cases given as JSON; prints one result per case ("True", "False" or "RAISES ...").
function python(cases) {
  const harness = `
import json, sys
for c in json.load(sys.stdin):
    try:
        print(verify(c["secret"], c["body"].encode(), c["header"], c["key"], c.get("tol", 300)))
    except Exception as e:
        print("RAISES " + type(e).__name__)
`;
  const r = spawnSync("python3", ["-c", block("python") + harness], { input: JSON.stringify(cases), encoding: "utf8" });
  assert.equal(r.status, 0, r.stderr);
  return r.stdout.trim().split("\n");
}

test("README example request: src/sign.js produces its signature, and both verifiers accept it", () => {
  const [head, body] = block("http").split("\n\n");
  const key = head.match(/^idempotency-key: (.+)$/m)[1];
  const header = head.match(/^x-signature: (.+)$/m)[1];
  const t = Number(header.match(/t=(\d+)/)[1]);
  const raw = body.trim() + "\n";
  assert.equal(sign("quickstart-secret", raw, key, t * 1000), header);
  assert.equal(verify("quickstart-secret", raw, header, { key, now: t * 1000 }), true);
  assert.deepEqual(python([{ secret: "quickstart-secret", body: raw, header, key, tol: 10 ** 12 }]), ["True"]);
});

test("README Python verifier: real signatures pass; tampering, other keys, old or malformed headers and a missing key fail without raising", () => {
  const now = Date.now();
  const t = Math.floor(now / 1000);
  const body = '{"speed":44.65}\n';
  const header = sign("s3cret", body, "fleet.eu-0-1-1", now);
  const forged = `t=${t},v1=${"a".repeat(64)}`;
  const cases = [
    { secret: "s3cret", body, header, key: "fleet.eu-0-1-1" },
    { secret: "s3cret", body: '{"speed":99}\n', header, key: "fleet.eu-0-1-1" },
    { secret: "s3cret", body, header, key: "fleet.eu-0-9-9" },
    { secret: "s3cret", body, header: sign("s3cret", body, "fleet.eu-0-1-1", now - 301_000), key: "fleet.eu-0-1-1" },
    { secret: "s3cret", body, header: forged, key: null },
    { secret: "s3cret", body, header: null, key: "fleet.eu-0-1-1" },
    { secret: "s3cret", body, header: `t=²,v1=${"a".repeat(64)}`, key: "" },
    { secret: "s3cret", body: "", header: sign("s3cret", "", "", now), key: null },
  ];
  assert.deepEqual(python(cases), ["True", "False", "False", "False", "False", "False", "False", "True"]);
});
