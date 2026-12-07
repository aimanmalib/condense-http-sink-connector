// Quickstart receiver: accepts ndjson, checks the signature with the reference verifier and prints what arrived.
import http from "node:http";
import { gunzipSync } from "node:zlib";
import { verify } from "../../src/sign.js";

const secret = process.env.HMAC_SECRET || "";
let total = 0;
http
  .createServer((req, res) => {
    const parts = [];
    req.on("data", (c) => parts.push(c));
    req.on("end", () => {
      const raw = Buffer.concat(parts);
      const body = req.headers["content-encoding"] === "gzip" ? gunzipSync(raw).toString() : raw.toString();
      if (secret && !verify(secret, body, req.headers["x-signature"])) {
        console.log("refused: bad signature");
        res.writeHead(401).end();
        return;
      }
      const records = body.trim().split("\n").map((l) => JSON.parse(l));
      total += records.length;
      const last = records[records.length - 1];
      console.log(
        `${records.length} record(s), signature ${secret ? "ok" : "not checked"}, ${req.headers["idempotency-key"]} | last: ${last.vehicleId} ${last.speed_kmh} km/h | total ${total}`,
      );
      res.writeHead(200).end();
    });
  })
  .listen(8080, () => console.log("receiver listening on :8080"));
