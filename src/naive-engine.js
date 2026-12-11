import { FAULT_CODES } from "./config.js";
import { namespaceOf } from "./identity.js";

export class NaiveZkEngine {
  constructor() {
    this.engineKind = "naive-unfenced";
    this.now = 0;
    this.epoch = 1;
    this.leaderId = "leader-1";
    this.sessions = new Map();
    this.connections = new Map();
    this.nodes = new Map();
    this.watches = new Map();
    this.deliveries = [];
    this.cleanupExecutions = [];
    this.expiredSessionIds = new Set();
    this.ownershipClaims = [];
    this.faultCodes = new Set();
    this.faults = [];
    this.deliveryCountByWatch = new Map();
    this.metrics = {
      eventsProcessed: 0,
      reconnectsAccepted: 0,
      createsAccepted: 0,
      watchDeliveries: 0,
      snapshotSessionsRestored: 0,
      snapshotNodesRestored: 0
    };
  }

  addFault(code, details = {}) {
    this.faultCodes.add(code);
    this.faults.push({ code, at: this.now, ...details });
  }

  setTime(at) {
    if (Number.isFinite(Number(at))) {
      this.now = Math.max(this.now, Number(at));
    }
  }

  processEvent(event) {
    this.setTime(event.at);
    this.metrics.eventsProcessed += 1;
    switch (event.type) {
      case "cluster_start":
        return { ok: true };
      case "leader_failure":
        this.leaderId = event.serverId ?? this.leaderId;
        return { ok: true };
      case "elect_leader":
        this.epoch = event.epoch ?? this.epoch + 1;
        this.leaderId = event.leaderId ?? "follower-2";
        return { ok: true };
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
        return { ok: true, data: this.nodes.get(event.path)?.data ?? null };
      case "apply_snapshot":
        return this.applySnapshot(event);
      case "follower_request":
        if (event.requestType === "create_node") {
          const result = this.createNode(event);
          if (result.ok && event.sessionId === "sess-old") {
            this.addFault(FAULT_CODES.staleFollowerRequestAccepted, {
              path: event.path,
              sessionId: event.sessionId,
              serverId: event.serverId
            });
          }
          return result;
        }
        if (event.requestType === "set_data") {
          return this.setData(event);
        }
        return { ok: true };
      default:
        return { ok: true, ignored: true };
    }
  }

  connect(event) {
    const sessionId = event.sessionId;
    const connectionId = event.connectionId;
    const existing = this.sessions.get(sessionId);
    if (event.type === "reconnect" && this.expiredSessionIds.has(sessionId)) {
      this.addFault(FAULT_CODES.expiredSessionReconnectAccepted, {
        sessionId,
        connectionId,
        at: this.now
      });
    }
    const session = existing ?? { id: sessionId, clientId: event.clientId ?? "client", state: "active" };
    session.state = "active";
    session.currentConnectionId = connectionId;
    this.sessions.set(sessionId, session);
    this.connections.set(connectionId, {
      id: connectionId,
      sessionId,
      serverId: event.serverId ?? this.leaderId,
      state: "connected"
    });
    this.metrics.reconnectsAccepted += 1;
    return { ok: true, session };
  }

  expireSession(event) {
    const sessionId = event.sessionId;
    this.expiredSessionIds.add(sessionId);
    const session = this.sessions.get(sessionId);
    if (session) {
      session.state = "expired";
    }
    for (const node of [...this.nodes.values()]) {
      if (node.type === "ephemeral" && node.ownerSessionId === sessionId) {
        this.nodes.delete(node.path);
        this.cleanupExecutions.push({
          sessionId,
          path: node.path,
          nodeGeneration: node.nodeGeneration,
          at: this.now,
          reason: "session_expired"
        });
        this.notifyCommittedChange({
          type: "NodeDeleted",
          path: node.path,
          namespace: node.namespace,
          zxid: event.zxid ?? 0,
          at: this.now,
          fromNode: node
        });
      }
    }
    return { ok: true };
  }

  cleanupEphemeral(event) {
    const node = this.nodes.get(event.path);
    this.cleanupExecutions.push({
      sessionId: event.sessionId,
      path: event.path,
      nodeGeneration: node?.nodeGeneration ?? null,
      at: this.now,
      reason: event.reason ?? "delayed_cleanup"
    });
    if (node) {
      this.nodes.delete(event.path);
    }
    const sessionCleanups = this.cleanupExecutions.filter(
      (execution) => execution.sessionId === event.sessionId && execution.path === event.path
    );
    if (sessionCleanups.length > 1) {
      this.addFault(FAULT_CODES.duplicateEphemeralCleanup, {
        sessionId: event.sessionId,
        path: event.path,
        cleanupCount: sessionCleanups.length,
        finalOwner: node?.ownerSessionId ?? null
      });
    }
    return { ok: true, cleanupCount: sessionCleanups.length };
  }

  registerWatch(event) {
    const watch = {
      id: event.watchId,
      namespace: namespaceOf(event.path),
      path: event.path,
      kind: event.kind ?? "data",
      sessionId: event.sessionId,
      connectionId: event.connectionId,
      active: true,
      oneShot: true,
      registeredNodeGeneration:
        event.registeredNodeGeneration ?? this.nodes.get(event.path)?.nodeGeneration ?? null,
      registeredVersion: event.registeredVersion ?? this.nodes.get(event.path)?.version ?? null
    };
    this.watches.set(watch.id, watch);
    return { ok: true, watch };
  }

  deliverToWatch(watch, change, source) {
    const count = (this.deliveryCountByWatch.get(watch.id) ?? 0) + 1;
    this.deliveryCountByWatch.set(watch.id, count);
    const delivery = {
      watchId: watch.id,
      source,
      watchNamespace: watch.namespace,
      watchPath: watch.path,
      eventNamespace: change.namespace ?? namespaceOf(change.path),
      eventPath: change.path,
      eventType: change.type,
      eventZxid: change.zxid ?? null,
      fromNodeGeneration: change.fromNode?.nodeGeneration ?? null,
      fromVersion: change.fromNode?.version ?? null,
      at: change.at ?? this.now
    };
    this.deliveries.push(delivery);
    this.metrics.watchDeliveries += 1;

    if (delivery.watchNamespace !== delivery.eventNamespace || delivery.watchPath !== delivery.eventPath) {
      this.addFault(FAULT_CODES.crossNamespaceWatchDelivered, delivery);
    }
    if (
      delivery.fromNodeGeneration != null &&
      watch.registeredNodeGeneration != null &&
      delivery.fromNodeGeneration !== watch.registeredNodeGeneration
    ) {
      this.addFault(FAULT_CODES.staleWatchVersionDelivered, {
        watchId: watch.id,
        registeredNodeGeneration: watch.registeredNodeGeneration,
        eventNodeGeneration: delivery.fromNodeGeneration,
        eventPath: delivery.eventPath
      });
    }
    if (count > 1 && watch.oneShot) {
      this.addFault(FAULT_CODES.oneShotWatchMultipleDelivery, {
        watchId: watch.id,
        deliveryCount: count
      });
    }
    return delivery;
  }

  notifyCommittedChange(change) {
    const results = [];
    for (const watch of this.watches.values()) {
      if (watch.path === change.path) {
        results.push(this.deliverToWatch(watch, change, "committed_mutation"));
      }
    }
    return results;
  }

  dispatchWatchNotification(event) {
    const watch = this.watches.get(event.watchId);
    if (!watch) {
      return { ok: false, code: "WATCH_NOT_FOUND" };
    }
    const change = {
      type: event.eventType ?? "NodeDataChanged",
      path: event.path ?? watch.path,
      namespace: event.namespace ?? namespaceOf(event.path ?? watch.path),
      zxid: event.zxid,
      at: event.at,
      fromNode: {
        nodeGeneration: event.fromNodeGeneration ?? null,
        version: event.fromVersion ?? null
      }
    };
    const delivery = this.deliverToWatch(watch, change, "delayed_notification");
    return { ok: true, delivery };
  }

  createNode(event) {
    const path = event.path;
    const existing = this.nodes.get(path);
    const nodeGeneration = (existing?.nodeGeneration ?? 0) + 1;
    const node = {
      path,
      namespace: namespaceOf(path),
      type: event.ephemeral === true ? "ephemeral" : "persistent",
      data: event.data ?? "",
      version: 0,
      nodeGeneration,
      ownerSessionId: event.sessionId ?? null,
      ownerConnectionId: event.connectionId ?? null,
      ownerClientId: event.clientId ?? null
    };
    this.nodes.set(path, node);
    this.metrics.createsAccepted += 1;
    this.ownershipClaims.push({
      path,
      ownerSessionId: node.ownerSessionId,
      ownerConnectionId: node.ownerConnectionId,
      nodeGeneration,
      at: this.now,
      overwroteOwner: existing?.ownerSessionId ?? null
    });
    if (existing && event.ephemeral === true && existing.type === "ephemeral") {
      if (this.expiredSessionIds.has(event.sessionId)) {
        this.addFault(FAULT_CODES.expiredSessionCreateOverwrite, {
          path,
          sessionId: event.sessionId,
          previousOwner: existing.ownerSessionId,
          newNodeGeneration: nodeGeneration
        });
      }
    }
    this.notifyCommittedChange({
      type: "NodeCreated",
      path,
      namespace: node.namespace,
      zxid: event.zxid ?? 0,
      at: this.now,
      toNode: node
    });
    return { ok: true, node };
  }

  setData(event) {
    const node = this.nodes.get(event.path);
    if (!node) {
      this.nodes.set(event.path, {
        path: event.path,
        namespace: namespaceOf(event.path),
        type: "persistent",
        data: event.data ?? "",
        version: 0,
        nodeGeneration: 1,
        ownerSessionId: event.sessionId ?? null
      });
      return { ok: true, autoCreated: true };
    }
    const fromNode = { ...node };
    node.data = event.data ?? node.data;
    node.version += 1;
    this.notifyCommittedChange({
      type: "NodeDataChanged",
      path: node.path,
      namespace: node.namespace,
      zxid: event.zxid ?? 0,
      at: this.now,
      fromNode,
      toNode: { ...node }
    });
    return { ok: true, node };
  }

  applySnapshot(event) {
    for (const rawSession of event.sessions ?? []) {
      const sessionId = rawSession.id ?? rawSession.sessionId;
      this.sessions.set(sessionId, { ...rawSession, id: sessionId, state: "active", source: "snapshot" });
      this.metrics.snapshotSessionsRestored += 1;
      if (this.expiredSessionIds.has(sessionId)) {
        this.addFault(FAULT_CODES.snapshotResurrectsSession, {
          sessionId,
          snapshotId: event.snapshotId,
          snapshotEpoch: event.snapshotEpoch
        });
      }
    }
    for (const rawNode of event.ephemeralNodes ?? []) {
      this.nodes.set(rawNode.path, { ...rawNode, type: "ephemeral", namespace: namespaceOf(rawNode.path) });
      this.metrics.snapshotNodesRestored += 1;
      if (this.expiredSessionIds.has(rawNode.ownerSessionId)) {
        this.addFault(FAULT_CODES.snapshotResurrectsSession, {
          sessionId: rawNode.ownerSessionId,
          path: rawNode.path,
          snapshotId: event.snapshotId
        });
      }
    }
    for (const rawWatch of event.watches ?? []) {
      this.watches.set(rawWatch.id ?? rawWatch.watchId, { ...rawWatch, active: true });
    }
    return { ok: true };
  }
}
