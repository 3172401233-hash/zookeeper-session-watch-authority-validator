import { FAULT_CODES, PATHS, SLO_LIMITS } from "./config.js";
import { encodeZxid, namespaceOf } from "./identity.js";

function addCheck(checks, id, title, pass, details = {}) {
  const check = { id, title, pass: Boolean(pass), details };
  checks.push(check);
  return check;
}

function countAudit(engine, type) {
  if (engine.auditTypeCounts) {
    return engine.auditTypeCounts.get(type) ?? 0;
  }
  return engine.auditEvents.entries().filter((event) => event.type === type).length;
}

function outcomeAt(outcomes, at) {
  return outcomes.find((entry) => entry.event.at === at);
}

export function verifySafeCampaign(engine, context = {}) {
  const checks = [];
  const outcomes = context.outcomes ?? [];
  const load = context.load;
  const deliveries = engine.deliveredWatchEvents.entries();
  const deliveryByWatch = new Map();
  for (const delivery of deliveries) {
    if (!deliveryByWatch.has(delivery.watchId)) {
      deliveryByWatch.set(delivery.watchId, []);
    }
    deliveryByWatch.get(delivery.watchId).push(delivery);
  }

  addCheck(
    checks,
    "RUN-01",
    "确定性剧本无内部错误，普通负载达到成功率门禁",
    engine.metrics.unexpectedErrors === 0 &&
      Boolean(load?.pass) &&
      load.successRate >= SLO_LIMITS.normalSuccessRateMin,
    {
      unexpectedErrors: engine.metrics.unexpectedErrors,
      normalRequests: load?.count ?? 0,
      normalSucceeded: load?.succeeded ?? 0,
      successRate: load?.successRate ?? null,
      threshold: SLO_LIMITS.normalSuccessRateMin
    }
  );

  const authorityProblems = [];
  for (const node of engine.ephemeralNodes.entries()) {
    const session = engine.sessions.get(node.ownerSessionId);
    const connection = engine.connections.get(node.ownerConnectionId);
    if (
      !session ||
      session.state !== "active" ||
      !connection ||
      connection.state !== "connected" ||
      session.currentConnectionId !== connection.id
    ) {
      authorityProblems.push({ path: node.path, ownerSessionId: node.ownerSessionId });
    }
  }
  for (const watch of engine.watches.entries()) {
    const session = engine.sessions.get(watch.sessionId);
    const connection = engine.connections.get(watch.connectionId);
    if (!session || session.state !== "active" || !connection || connection.state !== "connected") {
      authorityProblems.push({ watchId: watch.id, sessionId: watch.sessionId });
    }
  }

  const lockA = engine.getNode(PATHS.leaderLockA);
  const oldSession = engine.sessions.get("sess-old");
  const newSession = engine.sessions.get("sess-new");
  addCheck(
    checks,
    "AUTH-01",
    "每个活动临时节点和 watch 只绑定一个有效会话/连接代次",
    authorityProblems.length === 0 &&
      lockA?.type === "ephemeral" &&
      lockA.ownerSessionId === "sess-new" &&
      lockA.ownerConnectionId === "conn-new-1" &&
      lockA.nodeGeneration === 2 &&
      newSession?.state === "active" &&
      oldSession?.state === "expired" &&
      engine.sessionTombstones.has("sess-old") &&
      !engine.connections.has("conn-old-retry"),
    {
      authorityProblems,
      lockA: lockA
        ? {
            path: lockA.path,
            nodeGeneration: lockA.nodeGeneration,
            ownerSessionId: lockA.ownerSessionId,
            ownerConnectionId: lockA.ownerConnectionId
          }
        : null,
      activeWatches: engine.watches.size,
      activeEphemeralNodes: engine.ephemeralNodes.size
    }
  );

  const reconnectOld = outcomeAt(outcomes, 2100)?.result;
  const createOldRetry = outcomeAt(outcomes, 2110)?.result;
  const followerOldCreate = outcomeAt(outcomes, 2150)?.result;
  const snapshotOutcome = outcomes.find((entry) => entry.event.type === "apply_snapshot")?.result;
  addCheck(
    checks,
    "SESSION-01",
    "过期会话不能经重连、延迟创建、follower 请求或快照回放复活",
    reconnectOld?.code === "SESSION_EXPIRED" &&
      createOldRetry?.code === "SESSION_EXPIRED" &&
      followerOldCreate?.code === "SESSION_EXPIRED" &&
      snapshotOutcome?.blockedExpiredSessions?.includes("sess-old") === true &&
      snapshotOutcome?.blockedEphemeralNodes?.some((node) => node.path === PATHS.leaderLockA) === true &&
      engine.metrics.reconnectsRejected >= 1 &&
      engine.metrics.snapshotBlockedSessions >= 1 &&
      engine.metrics.snapshotBlockedNodes >= 1,
    {
      reconnectOld,
      createOldRetry,
      followerOldCreate,
      snapshot: snapshotOutcome
        ? {
            restoredSessions: snapshotOutcome.restoredSessions,
            blockedExpiredSessions: snapshotOutcome.blockedExpiredSessions,
            restoredEphemeralNodes: snapshotOutcome.restoredEphemeralNodes,
            blockedEphemeralNodes: snapshotOutcome.blockedEphemeralNodes
          }
        : null
    }
  );

  const handover = engine.handover;
  addCheck(
    checks,
    "LOCK-01",
    "Leader 锁在故障开始后 3 秒内完成唯一权威移交",
    handover?.status === "completed" &&
      handover.startedAt === 1500 &&
      handover.completedAt === 2000 &&
      handover.durationMs === 500 &&
      handover.durationMs <= SLO_LIMITS.handoffMaxMs &&
      handover.ownerSessionId === "sess-new" &&
      lockA?.createdZxid === encodeZxid(2, 3),
    { handover, limitMs: SLO_LIMITS.handoffMaxMs }
  );

  const cleanupReceipt = engine.cleanupLedger.get(`cleanup:sess-old:${PATHS.leaderLockA}`);
  addCheck(
    checks,
    "EPH-01",
    "旧临时节点代次只清理一次，延迟清理和快照不能重复删除新锁",
    cleanupReceipt?.nodeGeneration === 1 &&
      cleanupReceipt?.zxid === encodeZxid(2, 2) &&
      engine.metrics.ephemeralCleanups === 1 &&
      countAudit(engine, "EPHEMERAL_NODE_CLEANED") === 1 &&
      engine.metrics.cleanupIdempotentReplays >= 1 &&
      lockA?.nodeGeneration === 2 &&
      lockA?.ownerSessionId === "sess-new",
    {
      cleanupReceipt,
      ephemeralCleanups: engine.metrics.ephemeralCleanups,
      idempotentReplays: engine.metrics.cleanupIdempotentReplays,
      cleanedAuditCount: countAudit(engine, "EPHEMERAL_NODE_CLEANED")
    }
  );

  const expectedDeliveries = [
    { watchId: "watch-b-init", eventType: "NodeDataChanged", path: PATHS.leaderLockB, zxid: encodeZxid(1, 6) },
    { watchId: "watch-a-old", eventType: "NodeDataChanged", path: PATHS.leaderLockA, zxid: encodeZxid(1, 5) },
    { watchId: "watch-a-delete", eventType: "NodeDeleted", path: PATHS.leaderLockA, zxid: encodeZxid(2, 2) },
    { watchId: "watch-b-current", eventType: "NodeDataChanged", path: PATHS.leaderLockB, zxid: encodeZxid(2, 4) },
    { watchId: "watch-a-new", eventType: "NodeDataChanged", path: PATHS.leaderLockA, zxid: encodeZxid(2, 5) }
  ];
  const deliveryExpectationProblems = [];
  for (const expected of expectedDeliveries) {
    const actual = deliveryByWatch.get(expected.watchId) ?? [];
    if (actual.length !== 1) {
      deliveryExpectationProblems.push({ watchId: expected.watchId, count: actual.length });
      continue;
    }
    const delivery = actual[0];
    if (
      delivery.eventType !== expected.eventType ||
      delivery.path !== expected.path ||
      delivery.eventZxid !== expected.zxid ||
      delivery.namespace !== namespaceOf(expected.path)
    ) {
      deliveryExpectationProblems.push({ watchId: expected.watchId, expected, actual: delivery });
    }
  }
  const watchANew = deliveryByWatch.get("watch-a-new")?.[0];
  const watchAOld = deliveryByWatch.get("watch-a-old")?.[0];
  const watchBCurrent = deliveryByWatch.get("watch-b-current")?.[0];
  const watchADelete = deliveryByWatch.get("watch-a-delete")?.[0];
  const stateMatch =
    watchANew?.fromNodeGeneration === 2 &&
    watchANew?.fromVersion === 0 &&
    watchANew?.registration.registeredNodeGeneration === 2 &&
    watchAOld?.fromNodeGeneration === 1 &&
    watchAOld?.fromVersion === 0 &&
    watchBCurrent?.fromNodeGeneration === 1 &&
    watchBCurrent?.fromVersion === 1 &&
    watchADelete?.eventType === "NodeDeleted" &&
    watchADelete?.fromNodeGeneration === 1;
  addCheck(
    checks,
    "WATCH-01",
    "一次性 watch 只投递一次，且事件严格对应注册时节点状态和 zxid",
    deliveryExpectationProblems.length === 0 &&
      stateMatch &&
      engine.metrics.watchesDelivered === expectedDeliveries.length &&
      deliveries.every((delivery) => delivery.namespace === namespaceOf(delivery.path)),
    {
      deliveryCount: deliveries.length,
      problems: deliveryExpectationProblems,
      watchANew,
      watchAOld,
      watchBCurrent,
      watchADelete
    }
  );

  addCheck(
    checks,
    "WATCH-02",
    "延迟旧版本、重复投递和跨 namespace watch 事件全部被拦截",
    engine.metrics.crossNamespaceBlocked === 1 &&
      engine.metrics.watchVersionBlocked === 1 &&
      engine.metrics.watchDuplicateBlocked === 2 &&
      countAudit(engine, "WATCH_NOTIFICATION_BLOCKED") === 2 &&
      countAudit(engine, "WATCH_DUPLICATE_DELIVERY_BLOCKED") === 2,
    {
      crossNamespaceBlocked: engine.metrics.crossNamespaceBlocked,
      versionBlocked: engine.metrics.watchVersionBlocked,
      duplicateBlocked: engine.metrics.watchDuplicateBlocked,
      blockedAudits: countAudit(engine, "WATCH_NOTIFICATION_BLOCKED"),
      duplicateAudits: countAudit(engine, "WATCH_DUPLICATE_DELIVERY_BLOCKED")
    }
  );

  const lockB = engine.getNode(PATHS.leaderLockB);
  const healthB = engine.getNode(PATHS.healthStateB);
  const otherA = engine.getNode(PATHS.otherStateA);
  const namespaceLoad = load?.byNamespace ?? {};
  const namespaceTrafficPass = Object.values(namespaceLoad).every(
    (bucket) => bucket.total > 0 && bucket.succeeded === bucket.total && bucket.failed === 0
  );
  addCheck(
    checks,
    "NS-01",
    "未受影响 namespace 的路径、watch 和读写负载保持隔离与可用",
    lockB?.exists !== false &&
      lockB?.ownerSessionId === "sess-b-health" &&
      lockB?.version >= 2 &&
      Boolean(healthB) &&
      healthB.namespace === "ns-b" &&
      otherA?.namespace === "ns-a" &&
      Object.values(namespaceLoad).every((bucket) => bucket.total > 0 && bucket.succeeded === bucket.total),
    {
      lockB: lockB ? { path: lockB.path, version: lockB.version, ownerSessionId: lockB.ownerSessionId } : null,
      healthB: healthB ? { path: healthB.path, data: healthB.data, version: healthB.version } : null,
      otherA: otherA ? { path: otherA.path, data: otherA.data, version: otherA.version } : null,
      loadByNamespace: namespaceLoad
    }
  );

  addCheck(
    checks,
    "SLO-01",
    "正常请求成功率不低于 99.9%，leader 移交不超过 3 秒",
    load?.successRate >= SLO_LIMITS.normalSuccessRateMin &&
      handover?.durationMs <= SLO_LIMITS.handoffMaxMs,
    {
      successRate: load?.successRate,
      threshold: SLO_LIMITS.normalSuccessRateMin,
      durationMs: handover?.durationMs,
      handoffMaxMs: SLO_LIMITS.handoffMaxMs,
      latencyMs: load?.latencyMs
    }
  );

  const resources = engine.resourceStats();
  const memoryViolations = Object.values(resources).filter(
    (stats) => stats.peakEntries > stats.maxEntries || stats.peakBytes > stats.maxBytes
  );
  addCheck(
    checks,
    "MEM-01",
    "session、连接、临时节点、watch、等待请求和审计结构均遵守硬上限",
    memoryViolations.length === 0,
    {
      resources,
      violations: memoryViolations.map((stats) => stats.name)
    }
  );

  const zxidProblems = [];
  for (const node of [...engine.ephemeralNodes.entries(), ...engine.persistentNodes.entries()]) {
    if (node.createdZxid > node.modifiedZxid) {
      zxidProblems.push({ path: node.path, createdZxid: node.createdZxid, modifiedZxid: node.modifiedZxid });
    }
  }
  addCheck(
    checks,
    "ZXID-01",
    "所有已接受状态写入的 zxid 单调且节点代次连续",
    zxidProblems.length === 0 && engine.lastZxid >= encodeZxid(2, 7),
    { zxidProblems, lastZxid: engine.lastZxid, commitCount: engine.commitCount }
  );

  addCheck(
    checks,
    "FOLLOWER-01",
    "Follower 延迟写请求被权威围栏拒绝，正常 follower 转发成功",
    followerOldCreate?.ok === false &&
      outcomeAt(outcomes, 2700)?.result?.ok === true &&
      engine.metrics.followerRejected >= 1 &&
      engine.metrics.followerForwarded >= 1,
    {
      followerOldCreate,
      normalFollowerWrite: outcomeAt(outcomes, 2700)?.result,
      followerRejected: engine.metrics.followerRejected,
      followerForwarded: engine.metrics.followerForwarded
    }
  );

  return { pass: checks.every((check) => check.pass), checks };
}

export function verifyNegativeControl(naive) {
  const requiredCodes = Object.values(FAULT_CODES);
  const observedCodes = [...naive.faultCodes].sort();
  const missingCodes = requiredCodes.filter((code) => !naive.faultCodes.has(code));
  const check = {
    id: "NEG-01",
    title: "朴素无围栏实现复现题述全部关键故障",
    pass: missingCodes.length === 0,
    details: {
      requiredCodes,
      observedCodes,
      missingCodes,
      faultEvents: naive.faults.length,
      watchDeliveries: naive.deliveries.length,
      cleanupExecutions: naive.cleanupExecutions.length,
      ownershipClaims: naive.ownershipClaims.length
    }
  };
  return { pass: check.pass, checks: [check], observedCodes, missingCodes };
}
