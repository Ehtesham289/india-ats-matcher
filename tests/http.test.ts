import { afterAll, beforeAll, describe, expect, it } from "vitest";
import http from "node:http";
import type { AddressInfo } from "node:net";
import { fetchText } from "../src/tools/http.js";

/**
 * Harvesting reads servers this project does not control. One that answers
 * with an endless or enormous body must cost a failed source, not the process.
 */
let server: http.Server;
let base: string;
let hits = 0;

beforeAll(async () => {
  delete process.env.JOBSEARCH_OFFLINE;
  process.env.JOBSEARCH_MAX_BODY_MB = "1";
  server = http.createServer((req, res) => {
    hits++;
    const big = Buffer.alloc(2 * 1024 * 1024, "a");
    if (req.url === "/declared") {
      res.writeHead(200, { "content-length": String(big.length) });
      res.end(big);
    } else if (req.url === "/chunked") {
      res.writeHead(200, { "content-type": "text/plain" });
      res.write(big.subarray(0, 600_000));
      res.end(big.subarray(600_000));
    } else {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ jobs: ["Backend Engineer, Bengaluru"] }));
    }
  });
  await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
  base = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
});

afterAll(async () => {
  delete process.env.JOBSEARCH_MAX_BODY_MB;
  await new Promise<void>((r) => server.close(() => r()));
});

describe("response size cap", () => {
  it("reads a normal answer", async () => {
    const res = await fetchText(`${base}/ok`);
    expect(res.ok).toBe(true);
    expect(res.body).toContain("Bengaluru");
  });

  it("refuses an oversized body, declared or streamed, without retrying it", async () => {
    for (const path of ["/declared", "/chunked"]) {
      hits = 0;
      const res = await fetchText(`${base}${path}`);
      expect(res.ok, path).toBe(false);
      expect(res.error, path).toMatch(/larger than 1 MB/);
      expect(hits, path).toBe(1);
    }
  });
});
