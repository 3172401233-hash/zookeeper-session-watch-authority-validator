import { BoundedMap, BoundedRing } from "./bounded.js";
import { RESOURCE_LIMITS, NAMESPACES, PATHS } from "./config.js";
import {
  assertAbsoluteZnodePath,
  compareZxid,
  createIdFactory,
  encodeZxid,
  namespaceOf
} from "./identity.js";

const cleanupKey = (sessionId, path) => `cleanup:${sessionId}:${path}`;

export class AuthorityZkEngine {
  constructor(options = {}) {
    this.engineKind = "safe-authority";
    const overrides = options.limits ?? {};
    const limit = (name) => ({ ...RESOURCE_LIMITS[name], ...(overrides[name] ?? {}) });

    this.sessions = new BoundedMap("sessions", limit("sessions"));
    this.connections = new BoundedMap("connections", limit("connections"));
    this.ephemeralNodes = new BoundedMap("ephemeralNodes", limit("ephemeralNodes"));
    this.persistentNodes = new BoundedMap("persistentNodes", limit("persistentNodes"));
    this.watches = new BoundedMap("watches", limit("watches"));
    this.pendingRequests = new BoundedMap("pendingRequests", limit("pendingRequests"));
    this.cleanupLedger = new BoundedMap("cleanupLedger", limit("cleanupLedger"));
    this.sessionTombstones = new BoundedMap("sessionTombstones", limit("sessionTombstones"));
    this.auditEvents = new BoundedRing("auditEvents", limit("auditEvents"));
    this.deliveredWatchEvents = new BoundedRing("deliveredWatchEvents", limit("deliveredWatchEvents"));
    this.latencySamples = new BoundedRing("latencySamples", limit("latencySamples"));

    this.servers = new Map([
      ["leader-1", { id: "leader-1", role: "leader", epoch: 1, alive: true }],
      ["follower-2", { id: "follower-2", role: "follower", epoch: 1, alive: true }],
      ["follower-3", { id: "follower-3", role: "follower", epoch: 1, alive: true }]
    ]);
    this.pathIncarnations = new Map();
    this.idFactory = createIdFactory("zk");
    this.auditSequence = 0;
    this.deliverySequence = 0;
    this.changeSequence = 0;
    this.requestSequence = 0;
    this.auditTypeCounts = new Map();

    this.now = options.now ?? 0;
    this.epoch = 1;
    this.leaderId = "leader-1";
    this.commitSequence = 0;
    this.lastZxid = 0;
    this.commitCount = 0;
    this.handover = null;

    this.metrics = {
      eventsProcessed: 0,
      requestsTotal: 0,
      requestsSucceeded: 0,
      requestsFailed: 0,
      normalRequestsTotal: 0,
      normalRequestsSucceeded: 0,
      unexpectedErrors: 0,
      sessionsCreated: 0,
      sessionsExpired: 0,
      reconnectsAccepted: 0,
      reconnectsRejected: 0,
      ephemeralCreated: 0,
      ephemeralCleanups: 0,
      cleanupIdempotentReplays: 0,
      watchesRegistered: 0,
      watchesDelivered: 0,
      watchDuplicateBlocked: 0,
      watchVersionBlocked: 0,
      crossNamespaceBlocked: 0,
      snapshotBlockedSessions: 0,
      snapshotBlockedNodes: 0,
      followerForwarded: 0,
      followerRejected: 0,
      rejectedCodes: {}
    };
  }

  audit(type, details = {}) {
    this.auditSequence += 1;
    this.auditTypeCounts.set(type, (this.auditTypeCounts.get(type) ?? 0) + 1);
    return this.auditEvents.push({ auditSeq: this.auditSequence, at: this.now, type, ...details });
  }

  recordLatency(milliseconds) {
    return this.latencySamples.push(Number(milliseconds));
  }

  setTime(at) {
    if (Number.isFinite(Number(at))) {
      this.now = Math.max(this.now, Number(at));
    }
  }

  nextZxid() {
    this.commitSequence += 1;
    const zxid = encodeZxid(this.epoch, this.commitSequence);
    this.lastZxid = zxid;
    this.commitCount += 1;
    return zxid;
  }

  commit(type, details = {}) {
    const zxid = this.nextZxid();
    this.audit(`COMMIT_${type}`, { zxid, ...details });
    return zxid;
  }

  recordRejection(code) {
    this.metrics.rejectedCodes[code] = (this.metrics.rejectedCodes[code] ?? 0) + 1;
  }

  resourceStats() {
    return {
      sessions: this.sessions.stats(),
      connections: this.connections.stats(),
      ephemeralNodes: this.ephemeralNodes.stats(),
      persistentNodes: this.persistentNodes.stats(),
      watches: this.watches.stats(),
      pendingRequests: this.pendingRequests.stats(),
      cleanupLedger: this.cleanupLedger.stats(),
      sessionTombstones: this.sessionTombstones.stats(),
      auditEvents: this.auditEvents.stats(),
      deliveredWatchEvents: this.deliveredWatchEvents.stats(),
      latencySamples: this.latencySamples.stats()
    };
  }

  processEvent(event) {
    if (!event || typeof event !== "object") {
      throw new TypeError("event must be an object");
    }
    this.setTime(event.at);
    this.metrics.eventsProcessed += 1;

    switch (event.type) {
      case "cluster_start":
        this.audit("CLUSTER_START", { cluster: event.clusterId ?? "zk-authority-cluster" });
        return { ok: true, type: event.type };
      case "leader_failure":
        return this.handleLeaderFailure(event);
      case "elect_leader":
        return this.electLeader(event);
      case "connect":
      case "reconnect":
        return this.connect(event);
      case "expire_session":
        return this.expireSession(event);
      case "cleanup_ephemeral":
        return this.cleanupEphemeral(event);
      case "register_watch":
        return this.registerWatch(event);
      case "watch_notification":
        return this.dispatchWatchNotification(event);
      case "create_node":
        return this.createNode(event);
      case "set_data":
        return this.setData(event);
      case "get_data":
        return this.getData(event);
      case "apply_snapshot":
        return this.applySnapshot(event);
      case "follower_request":
        return this.handleFollowerRequest(event);
      default:
        this.audit("UNKNOWN_EVENT", { eventType: event.type });
        return { ok: false, code: "UNKNOWN_EVENT_TYPE", eventType: event.type };
    }
  }

  trackRequest(event, handler) {
    const requestId = event.requestId ?? `req-${++this.requestSequence}`;
    this.metrics.requestsTotal += 1;
    if (event.normal === true) {
      this.metrics.normalRequestsTotal += 1;
    }
    this.pendingRequests.set(requestId, { id: requestId, type: event.type, at: this.now });

    let result;
    try {
      result = handler(requestId);
    } catch (error) {
      this.metrics.requestsFailed += 1;
      this.metrics.unexpectedErrors += 1;
      this.audit("ENGINE_ERROR", { requestId, error: error.message, code: error.code ?? "ERROR" });
      this.pendingRequests.delete(requestId);
      throw error;
    }

    this.pendingRequests.delete(requestId);
    if (result && result.ok === false) {
      this.metrics.requestsFailed += 1;
      this.recordRejection(result.code ?? "REQUEST_REJECTED");
    } else {
      this.metrics.requestsSucceeded += 1;
      if (event.normal === true) {
        this.metrics.normalRequestsSucceeded += 1;
      }
    }
    return { ...(result ?? { ok: true }), requestId };
  }

  authorize(event) {
    const session = this.sessions.get(event.sessionId);
    if (!session) {
      return { ok: false, code: "SESSION_NOT_FOUND", session: null, connection: null };
    }
    if (session.state !== "active") {
      return { ok: false, code: "SESSION_EXPIRED", session, connection: null };
    }
    const connection = this.connections.get(event.connectionId);
    if (!connection) {
      return { ok: false, code: "CONNECTION_NOT_FOUND", session, connection: null };
    }
    if (connection.sessionId !== session.id) {
      return { ok: false, code: "CONNECTION_SESSION_MISMATCH", session, connection };
    }
    if (connection.state !== "connected") {
      return { ok: false, code: "CONNECTION_FENCED", session, connection };
    }
    if (session.currentConnectionId !== connection.id) {
      return { ok: false, code: "CONNECTION_SUPERSEDED", session, connection };
    }
    const server = this.servers.get(connection.serverId);
    if (server && server.alive === false) {
      return { ok: false, code: "SERVER_UNAVAILABLE", session, connection };
    }
    return { ok: true, session, connection };
  }

  handleLeaderFailure(event) {
    const serverId = event.serverId ?? this.leaderId;
    const server = this.servers.get(serverId);
    if (server) {
      server.alive = false;
      server.role = "failed";
    }
    for (const connection of this.connections.entries()) {
      if (connection.serverId === serverId && connection.state === "connected") {
        connection.state = "dead";
        connection.deadAt = this.now;
      }
    }
    if (!this.handover || this.handover.status !== "in_progress") {
      this.handover = {
        status: "in_progress",
        startedAt: this.now,
        oldLeaderId: serverId,
        electionAt: null,
        completedAt: null,
        durationMs: null,
        lockZxid: null,
        ownerSessionId: null
      };
    }
    this.audit("LEADER_FAILURE", { serverId, at: this.now });
    return { ok: true, handover: this.handover };
  }

  electLeader(event) {
    this.epoch = event.epoch ?? this.epoch + 1;
    this.commitSequence = 0;
    this.leaderId = event.leaderId ?? "follower-2";
    const server = this.servers.get(this.leaderId);
    if (server) {
      server.role = "leader";
      server.epoch = this.epoch;
      server.alive = true;
    }
    const zxid = this.commit("LEADER_ELECTED", { leaderId: this.leaderId, epoch: this.epoch });
    if (this.handover && this.handover.status === "in_progress") {
      this.handover.electionAt = this.now;
    }
    this.audit("LEADER_ELECTED", { leaderId: this.leaderId, epoch: this.epoch, zxid });
    return { ok: true, leaderId: this.leaderId, epoch: this.epoch, zxid, handover: this.handover };
  }

  connect(event) {
    const sessionId = event.sessionId ?? this.idFactory("sess");
    const connectionId = event.connectionId ?? this.idFactory("conn");

    if (this.sessionTombstones.has(sessionId) || this.sessions.get(sessionId)?.state === "expired") {
      this.metrics.reconnectsRejected += 1;
      this.recordRejection("SESSION_EXPIRED");
      this.audit("SESSION_RECONNECT_REJECTED", {
        sessionId,
        connectionId,
        code: "SESSION_EXPIRED",
        at: this.now
      });
      return { ok: false, code: "SESSION_EXPIRED", sessionId, connectionId };
    }

    const connection = {
      id: connectionId,
      sessionId,
      clientId: event.clientId ?? "client",
      serverId: event.serverId ?? this.leaderId,
      state: "connected",
      connectedAt: this.now,
      authorityEpoch: this.epoch
    };
    this.connections.set(connectionId, connection);

    const existingSession = this.sessions.get(sessionId);
    if (existingSession) {
      const previousConnectionId = existingSession.currentConnectionId;
      if (previousConnectionId && previousConnectionId !== connectionId) {
        const previous = this.connections.get(previousConnectionId);
        if (previous) {
          previous.state = "superseded";
          previous.supersededAt = this.now;
        }
      }
      existingSession.state = "active";
      existingSession.currentConnectionId = connectionId;
      existingSession.connectionGeneration += 1;
      existingSession.lastConnectedAt = this.now;
      this.metrics.reconnectsAccepted += 1;
      this.audit("SESSION_RECONNECTED", {
        sessionId,
        connectionId,
        connectionGeneration: existingSession.connectionGeneration,
        authorityEpoch: this.epoch
      });
      return { ok: true, session: existingSession, connection };
    }

    const session = {
      id: sessionId,
      clientId: event.clientId ?? "client",
      state: "active",
      createdAt: this.now,
      createdEpoch: this.epoch,
      createdZxid: this.lastZxid,
      currentConnectionId: connectionId,
      connectionGeneration: 1,
      expiredAt: null
    };
    this.sessions.set(sessionId, session);
    this.metrics.sessionsCreated += 1;
    this.audit("SESSION_CREATED", { sessionId, connectionId, epoch: this.epoch });
    return { ok: true, session, connection };
  }

  expireSession(event) {
    const sessionId = event.sessionId;
    const session = this.sessions.get(sessionId);

    if (this.sessionTombstones.has(sessionId) || session?.state === "expired") {
      this.metrics.cleanupIdempotentReplays += 1;
      const receipts = this.cleanupLedger.entries().filter((receipt) => receipt.sessionId === sessionId);
      this.audit("SESSION_EXPIRY_IDEMPOTENT", { sessionId, receiptCount: receipts.length });
      return { ok: true, reused: true, receipts };
    }
    if (!session) {
      return { ok: false, code: "SESSION_NOT_FOUND", sessionId };
    }

    const zxid = this.commit("SESSION_EXPIRED", {
      sessionId,
      reason: event.reason ?? "session_timeout"
    });
    session.state = "expired";
    session.expiredAt = this.now;
    session.expiryZxid = zxid;
    this.sessionTombstones.set(sessionId, {
      sessionId,
      expiredAt: this.now,
      zxid,
      reason: event.reason ?? "session_timeout"
    });
    this.metrics.sessionsExpired += 1;

    for (const connection of this.connections.entries()) {
      if (connection.sessionId === sessionId && connection.state === "connected") {
        connection.state = "expired";
        connection.expiredAt = this.now;
      }
    }

    for (const watch of [...this.watches.entries()]) {
      if (watch.sessionId === sessionId) {
        this.watches.delete(watch.id);
        this.audit("WATCH_REMOVED_BY_SESSION_EXPIRY", { watchId: watch.id, sessionId });
      }
    }

    const receipts = [];
    for (const node of this.ephemeralNodes.entries()) {
      if (node.ownerSessionId !== sessionId) {
        continue;
      }
      const key = cleanupKey(sessionId, node.path);
      if (this.cleanupLedger.has(key)) {
        continue;
      }
      const receipt = {
        cleanupId: `cleanup-${sessionId}-gen${node.nodeGeneration}`,
        sessionId,
        path: node.path,
        namespace: node.namespace,
        nodeGeneration: node.nodeGeneration,
        at: this.now,
        zxid,
        reason: "session_expired"
      };
      this.cleanupLedger.set(key, receipt);
      this.ephemeralNodes.delete(node.path);
      this.metrics.ephemeralCleanups += 1;
      this.audit("EPHEMERAL_NODE_CLEANED", receipt);
      this.emitChange({
        path: node.path,
        namespace: node.namespace,
        type: "NodeDeleted",
        at: this.now,
        zxid,
        fromNode: { ...node },
        toNode: null,
        changeId: this.nextChangeId()
      });
      receipts.push(receipt);
    }

    this.audit("SESSION_EXPIRED", { sessionId, zxid, cleanupCount: receipts.length });
    return { ok: true, zxid, receipts };
  }

  cleanupEphemeral(event) {
    const { sessionId, path } = event;
    const key = cleanupKey(sessionId, path);
    const existing = this.cleanupLedger.get(key);
    if (existing) {
      this.metrics.cleanupIdempotentReplays += 1;
      this.audit("EPHEMERAL_CLEANUP_IDEMPOTENT", { sessionId, path, cleanupId: existing.cleanupId });
      return { ok: true, reused: true, receipt: existing };
    }

    const node = this.ephemeralNodes.get(path);
    if (!node || node.ownerSessionId !== sessionId) {
      this.recordRejection("EPHEMERAL_OWNERSHIP_MISMATCH");
      this.audit("EPHEMERAL_CLEANUP_BLOCKED", {
        sessionId,
        path,
        currentOwner: node?.ownerSessionId ?? null
      });
      return {
        ok: false,
        code: "EPHEMERAL_OWNERSHIP_MISMATCH",
        currentOwnerSessionId: node?.ownerSessionId ?? null
      };
    }

    const zxid = this.commit("EPHEMERAL_CLEANUP", { sessionId, path });
    const receipt = {
      cleanupId: `cleanup-${sessionId}-gen${node.nodeGeneration}`,
      sessionId,
      path,
      namespace: node.namespace,
      nodeGeneration: node.nodeGeneration,
      at: this.now,
      zxid,
      reason: event.reason ?? "delayed_cleanup"
    };
    this.cleanupLedger.set(key, receipt);
    this.ephemeralNodes.delete(path);
    this.metrics.ephemeralCleanups += 1;
    this.audit("EPHEMERAL_NODE_CLEANED", receipt);
    this.emitChange({
      path,
      namespace: node.namespace,
      type: "NodeDeleted",
      at: this.now,
      zxid,
      fromNode: { ...node },
      toNode: null,
      changeId: this.nextChangeId()
    });
    return { ok: true, receipt };
  }

  getNode(path) {
    return this.ephemeralNodes.get(path) ?? this.persistentNodes.get(path) ?? null;
  }

  nextChangeId() {
    this.changeSequence += 1;
    return `change-${this.changeSequence}`;
  }

  registerWatch(event) {
    return this.trackRequest(event, () => this.registerWatchInternal(event));
  }

  registerWatchInternal(event) {
    const auth = this.authorize(event);
    if (!auth.ok) {
      return auth;
    }
    const path = assertAbsoluteZnodePath(event.path);
    const namespace = namespaceOf(path);
    if (!NAMESPACES.includes(namespace)) {
      return { ok: false, code: "UNKNOWN_NAMESPACE", namespace };
    }
    const kind = event.kind ?? "data";
    if (!["data", "exists", "children"].includes(kind)) {
      return { ok: false, code: "INVALID_WATCH_KIND", kind };
    }
    const watchId = event.watchId ?? `watch-${++this.watchSequence}`;
    if (this.watches.has(watchId)) {
      return { ok: false, code: "WATCH_ALREADY_EXISTS", watchId };
    }
    const node = this.getNode(path);
    const watch = {
      id: watchId,
      namespace,
      path,
      kind,
      oneShot: true,
      active: true,
      sessionId: auth.session.id,
      connectionId: auth.connection.id,
      clientId: auth.session.clientId,
      serverId: auth.connection.serverId,
      registeredAt: this.now,
      registeredZxid: this.lastZxid,
      registeredExists: Boolean(node),
      registeredVersion: node?.version ?? null,
      registeredNodeGeneration: node?.nodeGeneration ?? null
    };
    this.watches.set(watchId, watch);
    this.metrics.watchesRegistered += 1;
    this.audit("WATCH_REGISTERED", {
      watchId,
      namespace,
      path,
      kind,
      sessionId: watch.sessionId,
      connectionId: watch.connectionId,
      registeredNodeGeneration: watch.registeredNodeGeneration,
      registeredVersion: watch.registeredVersion,
      registeredZxid: watch.registeredZxid
    });
    return { ok: true, watch };
  }

  evaluateWatch(watch, change) {
    if (watch.namespace !== change.namespace || watch.path !== change.path) {
      return { ok: false, code: "CROSS_NAMESPACE_WATCH", reason: "watch path and event path differ" };
    }

    const session = this.sessions.get(watch.sessionId);
    const connection = this.connections.get(watch.connectionId);
    if (!session || session.state !== "active" || !connection || connection.state !== "connected") {
      return { ok: false, code: "WATCH_AUTHORITY_INVALID", reason: "watch session or connection is no longer valid" };
    }

    if (watch.kind === "exists") {
      if (watch.registeredExists && change.type !== "NodeDeleted") {
        return { ok: false, code: "WATCH_STATE_MISMATCH", reason: "exists watch expected deletion of existing node" };
      }
      if (!watch.registeredExists && change.type !== "NodeCreated") {
        return { ok: false, code: "WATCH_STATE_MISMATCH", reason: "exists watch expected creation of absent node" };
      }
      const sourceGeneration = change.type === "NodeCreated"
        ? change.toNode?.nodeGeneration
        : change.fromNode?.nodeGeneration;
      if (watch.registeredExists && sourceGeneration !== watch.registeredNodeGeneration) {
        return { ok: false, code: "WATCH_STATE_VERSION_MISMATCH", reason: "event belongs to another node incarnation" };
      }
      return { ok: true };
    }

    if (watch.kind === "children") {
      if (change.type !== "NodeChildrenChanged") {
        return { ok: false, code: "WATCH_STATE_MISMATCH", reason: "children watch expected child change" };
      }
      return { ok: true };
    }

    if (change.type === "NodeDataChanged") {
      if (change.fromNode?.nodeGeneration !== watch.registeredNodeGeneration) {
        return { ok: false, code: "WATCH_STATE_VERSION_MISMATCH", reason: "data event uses an old znode incarnation" };
      }
      if (change.fromNode?.version !== watch.registeredVersion) {
        return { ok: false, code: "WATCH_STATE_VERSION_MISMATCH", reason: "data event does not start at registered version" };
      }
      return { ok: true };
    }

    if (change.type === "NodeDeleted") {
      if (change.fromNode?.nodeGeneration !== watch.registeredNodeGeneration) {
        return { ok: false, code: "WATCH_STATE_VERSION_MISMATCH", reason: "deletion event uses an old znode incarnation" };
      }
      return { ok: true };
    }

    return { ok: false, code: "WATCH_STATE_MISMATCH", reason: `unsupported event type ${change.type}` };
  }

  recordWatchBlock(watch, change, decision, source) {
    if (decision.code === "CROSS_NAMESPACE_WATCH") {
      this.metrics.crossNamespaceBlocked += 1;
    } else if (decision.code === "WATCH_STATE_VERSION_MISMATCH" || decision.code === "WATCH_STATE_MISMATCH") {
      this.metrics.watchVersionBlocked += 1;
    }
    this.audit("WATCH_NOTIFICATION_BLOCKED", {
      source,
      watchId: watch.id,
      watchNamespace: watch.namespace,
      watchPath: watch.path,
      eventNamespace: change.namespace,
      eventPath: change.path,
      eventType: change.type,
      eventZxid: change.zxid,
      code: decision.code,
      reason: decision.reason
    });
    return decision;
  }

  deliverWatch(watch, change, source) {
    const decision = this.evaluateWatch(watch, change);
    if (!decision.ok) {
      return this.recordWatchBlock(watch, change, decision, source);
    }
    if (compareZxid(change.zxid ?? 0, watch.registeredZxid) <= 0) {
      return this.recordWatchBlock(watch, change, {
        ok: false,
        code: "WATCH_ZXID_NOT_AFTER_REGISTRATION",
        reason: "event is not newer than watch registration"
      }, source);
    }
    this.deliverySequence += 1;
    const delivery = {
      deliveryId: `watch-delivery-${this.deliverySequence}`,
      watchId: watch.id,
      namespace: watch.namespace,
      path: watch.path,
      kind: watch.kind,
      eventType: change.type,
      eventZxid: change.zxid,
      changeId: change.changeId ?? null,
      source,
      deliveredAt: change.at ?? this.now,
      fromNodeGeneration: change.fromNode?.nodeGeneration ?? null,
      toNodeGeneration: change.toNode?.nodeGeneration ?? null,
      fromVersion: change.fromNode?.version ?? null,
      toVersion: change.toNode?.version ?? null,
      registration: {
        registeredZxid: watch.registeredZxid,
        registeredNodeGeneration: watch.registeredNodeGeneration,
        registeredVersion: watch.registeredVersion
      }
    };
    this.deliveredWatchEvents.push(delivery);
    this.watches.delete(watch.id);
    watch.active = false;
    watch.firedAt = delivery.deliveredAt;
    watch.deliveryId = delivery.deliveryId;
    this.metrics.watchesDelivered += 1;
    this.audit("WATCH_DELIVERED", delivery);
    return { ok: true, delivery };
  }

  emitChange(change) {
    const deliveries = [];
    for (const watch of [...this.watches.entries()]) {
      if (watch.path !== change.path) {
        continue;
      }
      const result = this.deliverWatch(watch, change, "committed_mutation");
      deliveries.push({ watchId: watch.id, ...result });
    }
    return deliveries;
  }

  dispatchWatchNotification(event) {
    return this.trackRequest(event, () => this.dispatchWatchNotificationInternal(event));
  }

  dispatchWatchNotificationInternal(event) {
    const watchId = event.watchId;
    const watch = this.watches.get(watchId);
    if (!watch) {
      const priorDelivery = this.deliveredWatchEvents
        .entries()
        .find((delivery) => delivery.watchId === watchId);
      if (priorDelivery) {
        this.metrics.watchDuplicateBlocked += 1;
        this.audit("WATCH_DUPLICATE_DELIVERY_BLOCKED", {
          watchId,
          deliveryId: priorDelivery.deliveryId,
          eventId: event.eventId ?? null,
          eventPath: event.path ?? null
        });
        return { ok: false, code: "WATCH_ALREADY_FIRED", deliveryId: priorDelivery.deliveryId };
      }
      this.recordRejection("WATCH_NOT_FOUND");
      this.audit("WATCH_NOT_FOUND", { watchId, eventId: event.eventId ?? null });
      return { ok: false, code: "WATCH_NOT_FOUND", watchId };
    }

    const path = assertAbsoluteZnodePath(event.path ?? watch.path);
    const change = {
      type: event.eventType ?? "NodeDataChanged",
      namespace: event.namespace ?? namespaceOf(path),
      path,
      zxid: event.zxid ?? this.lastZxid,
      at: event.at ?? this.now,
      changeId: event.changeId ?? event.eventId ?? null,
      fromNode: {
        nodeGeneration: event.fromNodeGeneration ?? null,
        version: event.fromVersion ?? null
      },
      toNode: {
        nodeGeneration: event.toNodeGeneration ?? null,
        version: event.toVersion ?? null
      }
    };
    return this.deliverWatch(watch, change, "delayed_notification");
  }

  createNode(event) {
    return this.trackRequest(event, () => this.createNodeInternal(event));
  }

  createNodeInternal(event) {
    const auth = this.authorize(event);
    if (!auth.ok) {
      return auth;
    }
    const path = assertAbsoluteZnodePath(event.path);
    const namespace = namespaceOf(path);
    if (!NAMESPACES.includes(namespace)) {
      return { ok: false, code: "UNKNOWN_NAMESPACE", namespace };
    }
    if (this.getNode(path)) {
      return { ok: false, code: "NODE_EXISTS", path, currentOwnerSessionId: this.getNode(path)?.ownerSessionId ?? null };
    }

    const ephemeral = event.ephemeral === true;
    const nodeGeneration = (this.pathIncarnations.get(path) ?? 0) + 1;
    this.pathIncarnations.set(path, nodeGeneration);
    const zxid = this.commit("NODE_CREATED", { path, namespace, ephemeral, nodeGeneration });
    const node = {
      path,
      namespace,
      type: ephemeral ? "ephemeral" : "persistent",
      data: event.data ?? "",
      version: 0,
      nodeGeneration,
      createdAt: this.now,
      createdZxid: zxid,
      modifiedZxid: zxid,
      ownerSessionId: ephemeral ? auth.session.id : null,
      ownerConnectionId: ephemeral ? auth.connection.id : null,
      ownerClientId: ephemeral ? auth.session.clientId : null
    };
    (ephemeral ? this.ephemeralNodes : this.persistentNodes).set(path, node);
    this.metrics.nodesCreated = (this.metrics.nodesCreated ?? 0) + 1;
    if (ephemeral) {
      this.metrics.ephemeralCreated += 1;
    }
    this.audit("NODE_CREATED", {
      path,
      namespace,
      ephemeral,
      nodeGeneration,
      zxid,
      ownerSessionId: node.ownerSessionId
    });
    this.emitChange({
      path,
      namespace,
      type: "NodeCreated",
      at: this.now,
      zxid,
      fromNode: null,
      toNode: { ...node },
      changeId: this.nextChangeId()
    });
    if (ephemeral && path === PATHS.leaderLockA && this.handover?.status === "in_progress") {
      this.handover.status = "completed";
      this.handover.completedAt = this.now;
      this.handover.durationMs = this.now - this.handover.startedAt;
      this.handover.lockZxid = zxid;
      this.handover.ownerSessionId = node.ownerSessionId;
      this.handover.ownerConnectionId = node.ownerConnectionId;
      this.audit("LEADER_LOCK_HANDOFF_COMPLETED", { ...this.handover });
    }
    return { ok: true, zxid, node: { ...node } };
  }

  setData(event) {
    return this.trackRequest(event, () => this.setDataInternal(event));
  }

  setDataInternal(event) {
    const auth = this.authorize(event);
    if (!auth.ok) {
      return auth;
    }
    const path = assertAbsoluteZnodePath(event.path);
    const node = this.getNode(path);
    if (!node) {
      return { ok: false, code: "NODE_NOT_FOUND", path };
    }
    if (event.expectedVersion != null && node.version !== event.expectedVersion) {
      return {
        ok: false,
        code: "VERSION_MISMATCH",
        expectedVersion: event.expectedVersion,
        actualVersion: node.version
      };
    }
    const fromNode = { ...node };
    const zxid = this.commit("NODE_DATA_CHANGED", { path, versionBefore: node.version });
    node.data = event.data ?? node.data;
    node.version += 1;
    node.modifiedZxid = zxid;
    this.audit("NODE_DATA_CHANGED", { path, zxid, version: node.version, nodeGeneration: node.nodeGeneration });
    this.emitChange({
      path,
      namespace: node.namespace,
      type: "NodeDataChanged",
      at: this.now,
      zxid,
      fromNode,
      toNode: { ...node },
      changeId: this.nextChangeId()
    });
    return { ok: true, zxid, node: { ...node } };
  }

  getData(event) {
    return this.trackRequest(event, () => this.getDataInternal(event));
  }

  getDataInternal(event) {
    const auth = this.authorize(event);
    if (!auth.ok) {
      return auth;
    }
    const path = assertAbsoluteZnodePath(event.path);
    const node = this.getNode(path);
    if (!node) {
      return { ok: false, code: "NODE_NOT_FOUND", path };
    }
    return {
      ok: true,
      path,
      namespace: node.namespace,
      data: node.data,
      version: node.version,
      nodeGeneration: node.nodeGeneration,
      zxid: node.modifiedZxid
    };
  }

  applySnapshot(event) {
    const snapshot = {
      snapshotId: event.snapshotId ?? `snapshot-${this.idFactory()}`,
      serverId: event.serverId ?? "follower-3",
      epoch: event.snapshotEpoch ?? this.epoch,
      lastZxid: event.lastZxid ?? this.lastZxid
    };
    const snapshotId = snapshot.snapshotId;
    const result = {
      ok: true,
      snapshot,
      restoredSessions: [],
      blockedExpiredSessions: [],
      restoredEphemeralNodes: [],
      blockedEphemeralNodes: [],
      restoredWatches: [],
      blockedWatches: []
    };

    for (const rawSession of event.sessions ?? []) {
      const sessionId = rawSession.id ?? rawSession.sessionId;
      if (this.sessionTombstones.has(sessionId) || this.sessions.get(sessionId)?.state === "expired") {
        result.blockedExpiredSessions.push(sessionId);
        this.metrics.snapshotBlockedSessions += 1;
        this.audit("SNAPSHOT_EXPIRED_SESSION_BLOCKED", { snapshotId, sessionId });
        continue;
      }
      const session = {
        ...rawSession,
        id: sessionId,
        state: "active",
        source: "snapshot",
        restoredAt: this.now
      };
      this.sessions.set(sessionId, session);
      result.restoredSessions.push(sessionId);
    }

    for (const rawNode of event.ephemeralNodes ?? []) {
      const path = rawNode.path;
      const ownerSessionId = rawNode.ownerSessionId;
      const key = cleanupKey(ownerSessionId, path);
      const current = this.getNode(path);
      if (
        this.sessionTombstones.has(ownerSessionId) ||
        this.cleanupLedger.has(key) ||
        current
      ) {
        result.blockedEphemeralNodes.push({
          path,
          ownerSessionId,
          reason: this.sessionTombstones.has(ownerSessionId)
            ? "expired_session_tombstone"
            : this.cleanupLedger.has(key)
              ? "cleanup_already_recorded"
              : "newer_authoritative_node_exists"
        });
        this.metrics.snapshotBlockedNodes += 1;
        this.audit("SNAPSHOT_EPHEMERAL_NODE_BLOCKED", { snapshotId, path, ownerSessionId });
        continue;
      }
      const node = {
        namespace: namespaceOf(path),
        type: "ephemeral",
        data: "",
        version: 0,
        nodeGeneration: rawNode.nodeGeneration ?? 1,
        createdAt: this.now,
        createdZxid: rawNode.createdZxid ?? snapshot.lastZxid,
        modifiedZxid: rawNode.modifiedZxid ?? snapshot.lastZxid,
        ...rawNode,
        path,
        type: "ephemeral",
        namespace: namespaceOf(path),
        ownerSessionId
      };
      this.ephemeralNodes.set(path, node);
      result.restoredEphemeralNodes.push(path);
    }

    for (const rawWatch of event.watches ?? []) {
      const watchId = rawWatch.id ?? rawWatch.watchId;
      if (this.sessionTombstones.has(rawWatch.sessionId) || this.watches.has(watchId)) {
        result.blockedWatches.push(watchId);
        this.audit("SNAPSHOT_WATCH_BLOCKED", { snapshotId, watchId });
        continue;
      }
      this.watches.set(watchId, { ...rawWatch, id: watchId, active: true, source: "snapshot" });
      result.restoredWatches.push(watchId);
    }

    this.audit("SNAPSHOT_APPLIED_WITH_AUTHORITY_BARRIER", {
      snapshotId,
      restoredSessions: result.restoredSessions.length,
      blockedExpiredSessions: result.blockedExpiredSessions.length,
      restoredEphemeralNodes: result.restoredEphemeralNodes.length,
      blockedEphemeralNodes: result.blockedEphemeralNodes.length
    });
    return result;
  }

  handleFollowerRequest(event) {
    const requestType = event.requestType ?? event.request ?? event.type;
    this.audit("FOLLOWER_REQUEST_RECEIVED", {
      serverId: event.serverId ?? "follower-3",
      requestType,
      sessionId: event.sessionId
    });
    let result;
    if (requestType === "create_node") {
      result = this.createNode(event);
    } else if (requestType === "set_data") {
      result = this.setData(event);
    } else if (requestType === "get_data") {
      result = this.getData(event);
    } else {
      result = { ok: false, code: "UNSUPPORTED_FOLLOWER_REQUEST", requestType };
    }
    if (result.ok) {
      this.metrics.followerForwarded += 1;
    } else {
      this.metrics.followerRejected += 1;
    }
    return { ...result, routedVia: "follower_to_authority" };
  }
}
