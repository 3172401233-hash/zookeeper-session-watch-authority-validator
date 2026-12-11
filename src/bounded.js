import { Buffer } from "node:buffer";
import { CapacityExceededError } from "./errors.js";

export function byteSize(value) {
  return Buffer.byteLength(JSON.stringify(value ?? null), "utf8");
}

function recordSize(key, value) {
  return byteSize({ key, value });
}

export class BoundedMap {
  constructor(name, { maxEntries = Number.MAX_SAFE_INTEGER, maxBytes = Number.MAX_SAFE_INTEGER } = {}) {
    this.name = name;
    this.maxEntries = maxEntries;
    this.maxBytes = maxBytes;
    this.map = new Map();
    this.currentBytes = 0;
    this.peakEntries = 0;
    this.peakBytes = 0;
  }

  get size() {
    return this.map.size;
  }

  set(key, value) {
    const normalizedKey = String(key);
    const incomingBytes = recordSize(normalizedKey, value);
    const existing = this.map.get(normalizedKey);
    const existingBytes = existing ? existing.bytes : 0;
    const nextEntries = this.map.size + (existing ? 0 : 1);
    const nextBytes = this.currentBytes - existingBytes + incomingBytes;

    if (nextEntries > this.maxEntries || nextBytes > this.maxBytes) {
      throw new CapacityExceededError(this.name, "hard limit", {
        key: normalizedKey,
        attemptedEntries: nextEntries,
        maxEntries: this.maxEntries,
        attemptedBytes: nextBytes,
        maxBytes: this.maxBytes
      });
    }

    if (existing) {
      this.currentBytes -= existingBytes;
    }
    this.map.set(normalizedKey, { value, bytes: incomingBytes });
    this.currentBytes += incomingBytes;
    this.peakEntries = Math.max(this.peakEntries, this.map.size);
    this.peakBytes = Math.max(this.peakBytes, this.currentBytes);
    return this;
  }

  get(key) {
    return this.map.get(String(key))?.value;
  }

  has(key) {
    return this.map.has(String(key));
  }

  delete(key) {
    const existing = this.map.get(String(key));
    if (!existing) {
      return false;
    }
    this.currentBytes -= existing.bytes;
    this.map.delete(String(key));
    return true;
  }

  entries() {
    return [...this.map.values()].map((entry) => entry.value);
  }

  keys() {
    return [...this.map.keys()];
  }

  forEach(callback) {
    for (const [key, entry] of this.map) {
      callback(entry.value, key, this);
    }
  }

  clear() {
    this.map.clear();
    this.currentBytes = 0;
  }

  stats() {
    return {
      name: this.name,
      entries: this.map.size,
      bytes: this.currentBytes,
      maxEntries: this.maxEntries,
      maxBytes: this.maxBytes,
      peakEntries: this.peakEntries,
      peakBytes: this.peakBytes
    };
  }
}

export class BoundedRing {
  constructor(name, { maxEntries = Number.MAX_SAFE_INTEGER, maxBytes = Number.MAX_SAFE_INTEGER } = {}) {
    this.name = name;
    this.maxEntries = maxEntries;
    this.maxBytes = maxBytes;
    this.items = [];
    this.currentBytes = 0;
    this.peakEntries = 0;
    this.peakBytes = 0;
  }

  get size() {
    return this.items.length;
  }

  push(value) {
    const incomingBytes = byteSize(value);
    if (incomingBytes > this.maxBytes && this.maxBytes !== Number.MAX_SAFE_INTEGER) {
      throw new CapacityExceededError(this.name, "single record exceeds byte limit", {
        attemptedBytes: incomingBytes,
        maxBytes: this.maxBytes
      });
    }

    this.items.push(value);
    this.currentBytes += incomingBytes;

    while (
      this.items.length > 0 &&
      (this.items.length > this.maxEntries || this.currentBytes > this.maxBytes)
    ) {
      const removed = this.items.shift();
      this.currentBytes -= byteSize(removed);
    }

    this.peakEntries = Math.max(this.peakEntries, this.items.length);
    this.peakBytes = Math.max(this.peakBytes, this.currentBytes);
    return value;
  }

  entries() {
    return [...this.items];
  }

  stats() {
    return {
      name: this.name,
      entries: this.items.length,
      bytes: this.currentBytes,
      maxEntries: this.maxEntries,
      maxBytes: this.maxBytes,
      peakEntries: this.peakEntries,
      peakBytes: this.peakBytes
    };
  }
}
