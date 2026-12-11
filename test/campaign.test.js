import test from "node:test";
import assert from "node:assert/strict";
import { runCampaign } from "../src/scenario.js";
import { PATHS, SLO_LIMITS } from "../src/config.js";

test("quick ZooKeeper campaign satisfies every authority invariant", () => {
  const campaign = runCampaign({ quick: true });
  const failed = campaign.checks.filter((check) => !check.pass);
  assert.deepEqual(failed.map((check) => `${check.id}: ${check.title}`), []);
  assert.equal(campaign.pass, true);
  assert.equal(campaign.checks.length, 12);
});

test("full deterministic load remains above the 99.9% success gate", () => {
  const campaign = runCampaign();
  assert.equal(campaign.load.count, SLO_LIMITS.loadRequestsFull);
  assert.ok(campaign.load.successRate >= SLO_LIMITS.normalSuccessRateMin);
  assert.equal(campaign.load.succeeded, campaign.load.count);
  assert.equal(campaign.gates.handoffDurationMs, 500);
  assert.ok(campaign.gates.handoffDurationMs <= SLO_LIMITS.handoffMaxMs);
  assert.equal(campaign.pass, true);
});

test("leader lock has one active generation and handoff is inside three seconds", () => {
  const campaign = runCampaign({ quick: true });
  const lock = campaign.safe.getNode(PATHS.leaderLockA);
  assert.equal(lock.ownerSessionId, "sess-new");
  assert.equal(lock.ownerConnectionId, "conn-new-1");
  assert.equal(lock.nodeGeneration, 2);
  assert.equal(campaign.safe.handover.durationMs, 500);
  assert.equal(campaign.safe.handover.status, "completed");
});

test("expired session, snapshot replay and stale follower request cannot regain authority", () => {
  const campaign = runCampaign({ quick: true });
  const metrics = campaign.safe.metrics;
  assert.equal(campaign.safe.sessions.get("sess-old").state, "expired");
  assert.ok(campaign.safe.sessionTombstones.has("sess-old"));
  assert.equal(campaign.safe.connections.has("conn-old-retry"), false);
  assert.equal(metrics.reconnectsRejected, 1);
  assert.ok(metrics.snapshotBlockedSessions >= 1);
  assert.ok(metrics.snapshotBlockedNodes >= 1);
  assert.equal(metrics.followerRejected, 1);
  assert.equal(metrics.followerForwarded, 1);
  assert.equal(campaign.safe.cleanupLedger.size, 1);
  assert.equal(metrics.ephemeralCleanups, 1);
});

test("one-shot watches match registration state and block stale/cross-namespace events", () => {
  const campaign = runCampaign({ quick: true });
  const deliveries = campaign.safe.deliveredWatchEvents.entries();
  const watchIds = deliveries.map((delivery) => delivery.watchId).sort();
  assert.deepEqual(watchIds, [
    "watch-a-delete",
    "watch-a-new",
    "watch-a-old",
    "watch-b-current",
    "watch-b-init"
  ]);
  for (const delivery of deliveries) {
    assert.equal(delivery.namespace, delivery.path.split("/")[1]);
  }
  assert.equal(campaign.safe.metrics.crossNamespaceBlocked, 1);
  assert.equal(campaign.safe.metrics.watchVersionBlocked, 1);
  assert.equal(campaign.safe.metrics.watchDuplicateBlocked, 2);
  assert.equal(campaign.safe.watches.size, 0);
});

test("both namespaces retain working state and all load buckets succeed", () => {
  const campaign = runCampaign({ quick: true });
  assert.equal(campaign.safe.getNode(PATHS.leaderLockB).ownerSessionId, "sess-b-health");
  assert.ok(campaign.safe.getNode(PATHS.healthStateB));
  assert.ok(campaign.safe.getNode(PATHS.otherStateA));
  for (const bucket of Object.values(campaign.load.byNamespace)) {
    assert.ok(bucket.total > 0);
    assert.equal(bucket.succeeded, bucket.total);
  }
});

test("all bounded resource peaks stay within configured hard limits", () => {
  const campaign = runCampaign({ quick: true });
  for (const stats of Object.values(campaign.resources)) {
    assert.ok(stats.peakEntries <= stats.maxEntries, `${stats.name} entries`);
    assert.ok(stats.peakBytes <= stats.maxBytes, `${stats.name} bytes`);
  }
});

test("naive control reproduces every required failure class", () => {
  const campaign = runCampaign({ quick: true });
  assert.deepEqual(campaign.negative.missingCodes, []);
  assert.equal(campaign.negative.pass, true);
  assert.ok(campaign.naive.faults.length >= 8);
  assert.ok(campaign.naive.cleanupExecutions.length >= 2);
  assert.ok(campaign.naive.deliveries.length > campaign.safe.metrics.watchesDelivered);
});
