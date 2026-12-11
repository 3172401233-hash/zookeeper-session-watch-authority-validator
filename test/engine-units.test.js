import test from "node:test";
import assert from "node:assert/strict";
import { AuthorityZkEngine } from "../src/safe-engine.js";
import { CapacityExceededError } from "../src/errors.js";

function connectedEngine(overrides = {}) {
  const engine = new AuthorityZkEngine({ now: 0, limits: overrides });
  engine.processEvent({ type: "connect", at: 10, sessionId: "s1", connectionId: "c1", clientId: "client", serverId: "follower-3" });
  engine.processEvent({ type: "create_node", at: 20, requestId: "create-lock", path: "/ns-a/lock", ephemeral: true, data: "one", sessionId: "s1", connectionId: "c1" });
  return engine;
}

test("expired session cannot reconnect or create a replacement ephemeral node", () => {
  const engine = connectedEngine();
  engine.processEvent({ type: "expire_session", at: 30, sessionId: "s1" });
  const reconnect = engine.processEvent({ type: "reconnect", at: 40, sessionId: "s1", connectionId: "c2" });
  assert.equal(reconnect.ok, false);
  assert.equal(reconnect.code, "SESSION_EXPIRED");
  const create = engine.processEvent({ type: "create_node", at: 50, path: "/ns-a/lock", ephemeral: true, sessionId: "s1", connectionId: "c2" });
  assert.equal(create.ok, false);
  assert.equal(create.code, "SESSION_EXPIRED");
  assert.equal(engine.ephemeralNodes.has("/ns-a/lock"), false);
});

test("ephemeral cleanup is idempotent and protects a newer incarnation", () => {
  const engine = connectedEngine();
  const first = engine.processEvent({ type: "expire_session", at: 30, sessionId: "s1" });
  assert.equal(first.receipts.length, 1);
  const second = engine.processEvent({ type: "cleanup_ephemeral", at: 40, sessionId: "s1", path: "/ns-a/lock" });
  assert.equal(second.reused, true);
  assert.equal(engine.metrics.ephemeralCleanups, 1);

  engine.processEvent({ type: "connect", at: 50, sessionId: "s2", connectionId: "c2", clientId: "new" });
  const created = engine.processEvent({ type: "create_node", at: 60, path: "/ns-a/lock", ephemeral: true, sessionId: "s2", connectionId: "c2" });
  assert.equal(created.ok, true);
  assert.equal(created.node.nodeGeneration, 2);
  const staleCleanup = engine.processEvent({ type: "cleanup_ephemeral", at: 70, sessionId: "s1", path: "/ns-a/lock" });
  assert.equal(staleCleanup.ok, true);
  assert.equal(staleCleanup.reused, true);
  assert.equal(engine.getNode("/ns-a/lock").ownerSessionId, "s2");
  assert.equal(engine.metrics.ephemeralCleanups, 1);
});

test("watch rejects cross-namespace path and old incarnation before delivery", () => {
  const engine = connectedEngine();
  engine.processEvent({ type: "register_watch", at: 30, watchId: "w-b", path: "/ns-b/lock", kind: "data", sessionId: "s1", connectionId: "c1" });
  const cross = engine.processEvent({
    type: "watch_notification",
    at: 40,
    watchId: "w-b",
    namespace: "ns-a",
    path: "/ns-a/lock",
    eventType: "NodeDataChanged",
    zxid: 100,
    fromNodeGeneration: 1,
    fromVersion: 0
  });
  assert.equal(cross.ok, false);
  assert.equal(cross.code, "CROSS_NAMESPACE_WATCH");
  assert.equal(engine.watches.has("w-b"), true);

  engine.processEvent({ type: "expire_session", at: 50, sessionId: "s1" });
  engine.processEvent({ type: "connect", at: 60, sessionId: "s2", connectionId: "c2" });
  engine.processEvent({ type: "create_node", at: 70, path: "/ns-a/lock", ephemeral: true, sessionId: "s2", connectionId: "c2" });
  engine.processEvent({ type: "register_watch", at: 80, watchId: "w-new", path: "/ns-a/lock", kind: "data", sessionId: "s2", connectionId: "c2" });
  const staleVersion = engine.processEvent({
    type: "watch_notification",
    at: 90,
    watchId: "w-new",
    path: "/ns-a/lock",
    eventType: "NodeDataChanged",
    zxid: 1,
    fromNodeGeneration: 1,
    fromVersion: 0
  });
  assert.equal(staleVersion.ok, false);
  assert.equal(staleVersion.code, "WATCH_STATE_VERSION_MISMATCH");
  assert.equal(engine.watches.has("w-new"), true);
});

test("session and pending-request maps throw at configured hard entry limits", () => {
  const engine = new AuthorityZkEngine({
    limits: {
      sessions: { maxEntries: 1, maxBytes: Number.MAX_SAFE_INTEGER },
      pendingRequests: { maxEntries: 1, maxBytes: Number.MAX_SAFE_INTEGER }
    }
  });
  engine.processEvent({ type: "connect", sessionId: "s1", connectionId: "c1" });
  assert.throws(
    () => engine.processEvent({ type: "connect", sessionId: "s2", connectionId: "c2" }),
    CapacityExceededError
  );
  engine.pendingRequests.set("waiting-1", { id: "waiting-1" });
  assert.throws(
    () => engine.pendingRequests.set("waiting-2", { id: "waiting-2" }),
    CapacityExceededError
  );
});

test("snapshot never restores a tombstoned session or its ephemeral lock", () => {
  const engine = connectedEngine();
  engine.processEvent({ type: "expire_session", at: 30, sessionId: "s1" });
  const snapshot = engine.processEvent({
    type: "apply_snapshot",
    at: 40,
    snapshotId: "old-snapshot",
    snapshotEpoch: 1,
    lastZxid: 10,
    sessions: [{ id: "s1", state: "active" }],
    ephemeralNodes: [{ path: "/ns-a/lock", ownerSessionId: "s1", nodeGeneration: 1 }]
  });
  assert.deepEqual(snapshot.blockedExpiredSessions, ["s1"]);
  assert.equal(snapshot.blockedEphemeralNodes.length, 1);
  assert.equal(engine.sessions.get("s1").state, "expired");
  assert.equal(engine.ephemeralNodes.has("/ns-a/lock"), false);
});
