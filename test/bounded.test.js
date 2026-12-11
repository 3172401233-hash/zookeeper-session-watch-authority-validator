import test from "node:test";
import assert from "node:assert/strict";
import { BoundedMap, BoundedRing, byteSize } from "../src/bounded.js";

test("BoundedMap enforces entry count and reports peaks", () => {
  const map = new BoundedMap("sessions", { maxEntries: 2, maxBytes: Number.MAX_SAFE_INTEGER });
  map.set("s1", { id: "s1" });
  map.set("s2", { id: "s2" });
  assert.equal(map.size, 2);
  assert.throws(
    () => map.set("s3", { id: "s3" }),
    (error) => error.code === "CAPACITY_EXCEEDED"
  );

  map.delete("s1");
  map.set("s3", { id: "s3" });
  const stats = map.stats();
  assert.equal(stats.peakEntries, 2);
  assert.ok(stats.peakBytes > 0);
  assert.deepEqual(map.keys(), ["s2", "s3"]);
});

test("BoundedMap accounts replacement and byte limits", () => {
  const map = new BoundedMap("watches", { maxEntries: 10, maxBytes: 40 });
  map.set("w1", { path: "/a" });
  assert.throws(
    () => map.set("w1", { path: "/a-very-long-path-value" }),
    (error) => error.code === "CAPACITY_EXCEEDED"
  );
  assert.equal(map.get("w1").path, "/a");

  map.delete("w1");
  map.set("w2", { path: "/b" });
  assert.ok(map.stats().bytes <= 40);
});

test("BoundedRing evicts oldest entries while preserving a hard ceiling", () => {
  const ring = new BoundedRing("audit", { maxEntries: 3, maxBytes: Number.MAX_SAFE_INTEGER });
  for (const value of [1, 2, 3, 4]) {
    ring.push(value);
  }
  assert.deepEqual(ring.entries(), [2, 3, 4]);
  assert.equal(ring.stats().peakEntries, 3);
});

test("byteSize counts UTF-8 bytes including JSON encoding", () => {
  assert.equal(byteSize("abc"), Buffer.byteLength('"abc"', "utf8"));
  assert.equal(byteSize("中文"), Buffer.byteLength('"中文"', "utf8"));
});
