// Quickstart receiver: checks the signature over the raw bytes BEFORE inflating anything, then prints what arrived.
import http from "node:http";
import { gunzipSync } from "node:zlib";
import { verify } from "../../src/sign.js";

const secret = process.env.HMAC_SECRET || "";
const MAX_BODY = 4 * 1024 * 1024; // refuse bigger requests and bigger inflated bodies (gzip bombs)
let total = 0;
http
  .createServer((req, res) => {
    const parts = [];
    let size = 0;
    req.on("data", (c) => {
      size += c.length;
      if (size > MAX_BODY) req.destroy();
      else parts.push(c);
    });
    req.on("end", () => {
      const raw = Buffer.concat(parts);
      const key = req.headers["idempotency-key"] || "";
      if (secret && !verify(secret, raw, req.headers["x-signature"], { key })) {
        console.log("refused: bad signature");
        res.writeHead(401).end();
        return;
      }
      let body;
      try {
        body = req.headers["content-encoding"] === "gzip" ? gunzipSync(raw, { maxOutputLength: MAX_BODY }).toString() : raw.toString();
      } catch {
        res.writeHead(413).end();
        return;
      }
      const records = body.trim().split("\n").map((l) => JSON.parse(l));
      total += records.length;
      const last = records[records.length - 1];
      console.log(`${records.length} record(s), signature ${secret ? "ok" : "not checked"}, ${key} | last: ${last.vehicleId} ${last.speed_kmh} km/h | total ${total}`);
      res.writeHead(200).end();
    });
  })
  .listen(8080, () => console.log("receiver listening on :8080"));
