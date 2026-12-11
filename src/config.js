export const SLO_LIMITS = Object.freeze({
  handoffMaxMs: 3000,
  normalSuccessRateMin: 0.999,
  loadRequestsFull: 12000,
  loadRequestsQuick: 2000,
  loadSeed: 81975
});

export const NAMESPACES = Object.freeze(["ns-a", "ns-b"]);

export const PATHS = Object.freeze({
  leaderLockA: "/ns-a/leader-lock",
  leaderLockB: "/ns-b/leader-lock",
  healthStateB: "/ns-b/health/state",
  otherStateA: "/ns-a/other/state"
});

export const RESOURCE_LIMITS = Object.freeze({
  sessions: { maxEntries: 64, maxBytes: 512 * 1024 },
  connections: { maxEntries: 128, maxBytes: 1024 * 1024 },
  ephemeralNodes: { maxEntries: 256, maxBytes: 1024 * 1024 },
  watches: { maxEntries: 512, maxBytes: 2 * 1024 * 1024 },
  pendingRequests: { maxEntries: 1024, maxBytes: 4 * 1024 * 1024 },
  cleanupLedger: { maxEntries: 1024, maxBytes: 2 * 1024 * 1024 },
  sessionTombstones: { maxEntries: 256, maxBytes: 512 * 1024 },
  persistentNodes: { maxEntries: 256, maxBytes: 1024 * 1024 },
  auditEvents: { maxEntries: 2000, maxBytes: 2 * 1024 * 1024 },
  deliveredWatchEvents: { maxEntries: 2000, maxBytes: 1024 * 1024 },
  latencySamples: { maxEntries: 20000, maxBytes: 4 * 1024 * 1024 }
});

export const FAULT_CODES = Object.freeze({
  expiredSessionReconnectAccepted: "EXPIRED_SESSION_RECONNECT_ACCEPTED",
  expiredSessionCreateOverwrite: "EXPIRED_SESSION_CREATE_OVERWRITES_LEADER_LOCK",
  snapshotResurrectsSession: "SNAPSHOT_RESURRECTS_EXPIRED_SESSION",
  staleWatchVersionDelivered: "STALE_WATCH_OLD_VERSION_DELIVERED",
  crossNamespaceWatchDelivered: "CROSS_NAMESPACE_WATCH_DELIVERED",
  duplicateEphemeralCleanup: "DUPLICATE_EPHEMERAL_CLEANUP",
  oneShotWatchMultipleDelivery: "ONE_SHOT_WATCH_DELIVERED_MULTIPLE_TIMES",
  staleFollowerRequestAccepted: "STALE_FOLLOWER_REQUEST_AUTHORITY_BYPASS"
});
