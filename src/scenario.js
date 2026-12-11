import { AuthorityZkEngine } from "./safe-engine.js";
import { NaiveZkEngine } from "./naive-engine.js";
import { runNormalLoad } from "./performance.js";
import { verifySafeCampaign, verifyNegativeControl } from "./verify.js";
import { SLO_LIMITS } from "./config.js";

export const CAMPAIGN_NAME = "zookeeper-leader-switch-session-watch-authority";

export const CAMPAIGN_EVENTS = Object.freeze([
  { type: "cluster_start", at: 0, clusterId: "zk-authority-cluster" },
  { type: "connect", at: 100, sessionId: "sess-watch", connectionId: "conn-watch-1", clientId: "watch-client", serverId: "follower-3" },
  { type: "connect", at: 200, sessionId: "sess-health", connectionId: "conn-health-1", clientId: "health-client", serverId: "follower-2" },
  { type: "connect", at: 300, sessionId: "sess-b-health", connectionId: "conn-b-health-1", clientId: "namespace-b-owner", serverId: "follower-2" },
  { type: "connect", at: 550, sessionId: "sess-other", connectionId: "conn-other-1", clientId: "other-namespace-client", serverId: "leader-1" },
  { type: "connect", at: 700, sessionId: "sess-old", connectionId: "conn-old-1", clientId: "old-client", serverId: "leader-1" },

  { type: "create_node", at: 400, requestId: "core-create-health", path: "/ns-b/health/state", ephemeral: false, data: "ns-b-healthy", sessionId: "sess-health", connectionId: "conn-health-1" },
  { type: "create_node", at: 500, requestId: "core-create-b-lock", path: "/ns-b/leader-lock", ephemeral: true, data: "ns-b-leader-v0", sessionId: "sess-b-health", connectionId: "conn-b-health-1" },
  { type: "create_node", at: 650, requestId: "core-create-other", path: "/ns-a/other/state", ephemeral: false, data: "ns-a-other-ok", sessionId: "sess-other", connectionId: "conn-other-1" },
  { type: "create_node", at: 800, requestId: "core-create-a-old-lock", path: "/ns-a/leader-lock", ephemeral: true, data: "old-leader-owner", sessionId: "sess-old", connectionId: "conn-old-1" },

  { type: "register_watch", at: 900, watchId: "watch-b-init", path: "/ns-b/leader-lock", kind: "data", sessionId: "sess-watch", connectionId: "conn-watch-1" },
  { type: "register_watch", at: 950, watchId: "watch-a-old", path: "/ns-a/leader-lock", kind: "data", sessionId: "sess-watch", connectionId: "conn-watch-1" },

  { type: "set_data", at: 1100, requestId: "core-old-a-touch", path: "/ns-a/leader-lock", data: "old-leader-heartbeat", sessionId: "sess-old", connectionId: "conn-old-1" },
  { type: "register_watch", at: 1150, watchId: "watch-a-delete", path: "/ns-a/leader-lock", kind: "exists", sessionId: "sess-watch", connectionId: "conn-watch-1" },
  { type: "set_data", at: 1200, requestId: "core-b-touch-1", path: "/ns-b/leader-lock", data: "ns-b-leader-v1", sessionId: "sess-b-health", connectionId: "conn-b-health-1" },
  { type: "register_watch", at: 1250, watchId: "watch-b-current", path: "/ns-b/leader-lock", kind: "data", sessionId: "sess-watch", connectionId: "conn-watch-1" },
  { type: "set_data", at: 1300, requestId: "core-other-write-before-failover", path: "/ns-a/other/state", data: "other-before-failover", sessionId: "sess-other", connectionId: "conn-other-1" },

  { type: "leader_failure", at: 1500, serverId: "leader-1", reason: "heartbeat-timeout-and-partition" },
  { type: "elect_leader", at: 1700, leaderId: "follower-2", epoch: 2, reason: "quorum-election" },
  { type: "reconnect", at: 1750, sessionId: "sess-other", connectionId: "conn-other-2", clientId: "other-namespace-client", serverId: "follower-2" },

  { type: "expire_session", at: 1800, sessionId: "sess-old", reason: "session-timeout-after-leader-switch" },

  {
    type: "watch_notification",
    at: 1900,
    watchId: "watch-b-current",
    namespace: "ns-a",
    path: "/ns-a/leader-lock",
    eventId: "delayed-cross-ns-old-data",
    eventType: "NodeDataChanged",
    zxid: 4294967299,
    fromNodeGeneration: 1,
    fromVersion: 0,
    toNodeGeneration: 1,
    toVersion: 1
  },

  { type: "connect", at: 1950, sessionId: "sess-new", connectionId: "conn-new-1", clientId: "new-client", serverId: "follower-2" },
  { type: "create_node", at: 2000, requestId: "core-create-a-new-lock", path: "/ns-a/leader-lock", ephemeral: true, data: "new-leader-owner", sessionId: "sess-new", connectionId: "conn-new-1" },
  { type: "set_data", at: 2050, requestId: "core-b-touch-after-election", path: "/ns-b/leader-lock", data: "ns-b-leader-v2", sessionId: "sess-b-health", connectionId: "conn-b-health-1" },

  { type: "reconnect", at: 2100, sessionId: "sess-old", connectionId: "conn-old-retry", clientId: "old-client", serverId: "follower-3", recoveryAttempt: true },
  { type: "create_node", at: 2110, requestId: "core-old-retry-create", path: "/ns-a/leader-lock", ephemeral: true, data: "old-client-retry", sessionId: "sess-old", connectionId: "conn-old-retry" },
  {
    type: "follower_request",
    at: 2150,
    serverId: "follower-3",
    requestType: "create_node",
    requestId: "core-stale-follower-create",
    path: "/ns-a/leader-lock",
    ephemeral: true,
    data: "old-client-follower-retry",
    sessionId: "sess-old",
    connectionId: "conn-old-retry"
  },

  {
    type: "apply_snapshot",
    at: 2200,
    snapshotId: "snapshot-old-epoch-delayed",
    serverId: "follower-3",
    snapshotEpoch: 1,
    lastZxid: 4294967300,
    sessions: [{ id: "sess-old", clientId: "old-client", state: "active", createdAt: 700 }],
    ephemeralNodes: [
      {
        path: "/ns-a/leader-lock",
        data: "old-leader-owner",
        version: 1,
        nodeGeneration: 1,
        ownerSessionId: "sess-old",
        ownerConnectionId: "conn-old-1",
        ownerClientId: "old-client",
        createdZxid: 4294967298,
        modifiedZxid: 4294967299
      }
    ]
  },

  {
    type: "watch_notification",
    at: 2250,
    watchId: "watch-a-old",
    namespace: "ns-a",
    path: "/ns-a/leader-lock",
    eventId: "duplicate-old-a-data-event",
    eventType: "NodeDataChanged",
    zxid: 4294967299,
    fromNodeGeneration: 1,
    fromVersion: 0,
    toNodeGeneration: 1,
    toVersion: 1
  },

  {
    type: "register_watch",
    at: 2280,
    watchId: "watch-a-new",
    path: "/ns-a/leader-lock",
    kind: "data",
    sessionId: "sess-watch",
    connectionId: "conn-watch-1",
    registeredNodeGeneration: 2,
    registeredVersion: 0
  },
  {
    type: "watch_notification",
    at: 2300,
    watchId: "watch-a-new",
    namespace: "ns-a",
    path: "/ns-a/leader-lock",
    eventId: "delayed-old-generation-version",
    eventType: "NodeDataChanged",
    zxid: 4294967299,
    fromNodeGeneration: 1,
    fromVersion: 0,
    toNodeGeneration: 1,
    toVersion: 1
  },
  {
    type: "watch_notification",
    at: 2350,
    watchId: "watch-a-delete",
    namespace: "ns-a",
    path: "/ns-a/leader-lock",
    eventId: "duplicate-old-deletion-event",
    eventType: "NodeDeleted",
    zxid: 8589934594,
    fromNodeGeneration: 1,
    fromVersion: 1,
    toNodeGeneration: null,
    toVersion: null
  },

  {
    type: "cleanup_ephemeral",
    at: 2450,
    sessionId: "sess-old",
    path: "/ns-a/leader-lock",
    reason: "delayed-follower-cleanup-command"
  },

  { type: "set_data", at: 2500, requestId: "core-new-a-touch", path: "/ns-a/leader-lock", data: "new-leader-heartbeat", sessionId: "sess-new", connectionId: "conn-new-1" },
  { type: "follower_request", at: 2700, serverId: "follower-2", requestType: "set_data", requestId: "core-ns-b-normal-write", path: "/ns-b/health/state", data: "ns-b-write-during-recovery", sessionId: "sess-health", connectionId: "conn-health-1", normal: true },
  { type: "set_data", at: 2750, requestId: "core-other-write-after-reconnect", path: "/ns-a/other/state", data: "other-after-reconnect", sessionId: "sess-other", connectionId: "conn-other-2", normal: true }
]);

export function runCampaign(options = {}) {
  const quick = options.quick === true;
  const safe = new AuthorityZkEngine({ limits: options.limits });
  const naive = new NaiveZkEngine();
  const safeOutcomes = [];
  const naiveOutcomes = [];

  const orderedEvents = [...CAMPAIGN_EVENTS].sort((left, right) => left.at - right.at);
  for (const event of orderedEvents) {
    const eventId = event.eventId ?? `${event.type}:${event.at}`;
    safeOutcomes.push({ event, eventId, result: safe.processEvent(event) });
    naiveOutcomes.push({ event, eventId, result: naive.processEvent(event) });
  }

  const load = runNormalLoad(safe, {
    count: options.loadCount ?? (quick ? SLO_LIMITS.loadRequestsQuick : SLO_LIMITS.loadRequestsFull),
    seed: options.seed ?? SLO_LIMITS.loadSeed
  });
  const safeChecks = verifySafeCampaign(safe, { events: orderedEvents, outcomes: safeOutcomes, load });
  const negative = verifyNegativeControl(naive);
  const resources = safe.resourceStats();
  const pass = safeChecks.pass && negative.pass && load.pass;

  return {
    name: CAMPAIGN_NAME,
    pass,
    quick,
    events: orderedEvents,
    safe,
    naive,
    safeOutcomes,
    naiveOutcomes,
    load,
    checks: safeChecks.checks,
    negative,
    resources,
    gates: {
      handoffMaxMs: SLO_LIMITS.handoffMaxMs,
      handoffDurationMs: safe.handover?.durationMs ?? null,
      handoffCompleted: safe.handover?.status === "completed",
      normalSuccessRateMin: SLO_LIMITS.normalSuccessRateMin,
      normalSuccessRate: load.successRate,
      normalRequests: load.count
    }
  };
}
