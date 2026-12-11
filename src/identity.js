const ZXID_EPOCH_WIDTH = 4_294_967_296;

export function encodeZxid(epoch, sequence) {
  return epoch * ZXID_EPOCH_WIDTH + sequence;
}

export function parseZxid(zxid) {
  const value = Number(zxid);
  return {
    epoch: Math.floor(value / ZXID_EPOCH_WIDTH),
    sequence: value % ZXID_EPOCH_WIDTH
  };
}

export function compareZxid(left, right) {
  return Number(left) - Number(right);
}

export function assertAbsoluteZnodePath(path) {
  if (typeof path !== "string" || !path.startsWith("/") || path.includes("//")) {
    throw new TypeError(`invalid absolute znode path: ${String(path)}`);
  }
  const segments = path.split("/").filter(Boolean);
  if (segments.length === 0 || segments.some((segment) => segment === ".." || segment === ".")) {
    throw new TypeError(`invalid znode path: ${path}`);
  }
  return path.replace(/\/+$/, "") || "/";
}

export function namespaceOf(path) {
  const normalized = assertAbsoluteZnodePath(path);
  return normalized.split("/").filter(Boolean)[0];
}

export function pathMatchesNamespace(path, namespace) {
  return namespaceOf(path) === namespace;
}

export function createIdFactory(prefix) {
  let counter = 0;
  return (suffix = "") => {
    counter += 1;
    return `${prefix}-${counter}${suffix ? `-${suffix}` : ""}`;
  };
}

export function mulberry32(seed) {
  let state = seed >>> 0;
  return function random() {
    state += 0x6d2b79f5;
    let value = state;
    value = Math.imul(value ^ (value >>> 15), value | 1);
    value ^= value + Math.imul(value ^ (value >>> 7), value | 61);
    return ((value ^ (value >>> 14)) >>> 0) / 4294967296;
  };
}

export function percentile(sortedValues, ratio) {
  if (sortedValues.length === 0) {
    return 0;
  }
  const index = Math.min(sortedValues.length - 1, Math.ceil(ratio * sortedValues.length) - 1);
  return sortedValues[index];
}
