import { SLO_LIMITS, PATHS } from "./config.js";
import { mulberry32, percentile } from "./identity.js";

const LOAD_ACTORS = [
  { path: PATHS.healthStateB, sessionId: "sess-health", connectionId: "conn-health-1", namespace: "ns-b" },
  { path: PATHS.otherStateA, sessionId: "sess-other", connectionId: "conn-other-2", namespace: "ns-a" },
  { path: PATHS.leaderLockB, sessionId: "sess-b-health", connectionId: "conn-b-health-1", namespace: "ns-b" },
  { path: PATHS.leaderLockA, sessionId: "sess-new", connectionId: "conn-new-1", namespace: "ns-a" }
];

export function runNormalLoad(engine, options = {}) {
  const count = options.count ?? SLO_LIMITS.loadRequestsFull;
  const seed = options.seed ?? SLO_LIMITS.loadSeed;
  const startAt = options.startAt ?? 3000;
  const random = mulberry32(seed);
  const latencySamples = [];
  const byNamespace = {
    "ns-a": { total: 0, succeeded: 0, failed: 0 },
    "ns-b": { total: 0, succeeded: 0, failed: 0 }
  };
  let succeeded = 0;
  let failed = 0;

  for (let index = 0; index < count; index += 1) {
    const actor = LOAD_ACTORS[index % LOAD_ACTORS.length];
    const write = random() < 0.28;
    const requestType = write ? "set_data" : "get_data";
    const virtualLatencyMs = Number((0.12 + random() * 0.72 + (write ? 0.18 : 0)).toFixed(3));
    const result = engine.processEvent({
      type: requestType,
      requestId: `normal-load-${index}`,
      normal: true,
      at: startAt + Math.floor(index / 12),
      path: actor.path,
      sessionId: actor.sessionId,
      connectionId: actor.connectionId,
      data: write ? `deterministic-load-${seed}-${index}` : undefined
    });

    latencySamples.push(virtualLatencyMs);
    engine.recordLatency(virtualLatencyMs);
    byNamespace[actor.namespace].total += 1;
    if (result.ok) {
      succeeded += 1;
      byNamespace[actor.namespace].succeeded += 1;
    } else {
      failed += 1;
      byNamespace[actor.namespace].failed += 1;
    }
  }

  const sortedLatency = [...latencySamples].sort((left, right) => left - right);
  return {
    count,
    succeeded,
    failed,
    successRate: succeeded / count,
    threshold: SLO_LIMITS.normalSuccessRateMin,
    pass: succeeded / count >= SLO_LIMITS.normalSuccessRateMin,
    seed,
    latencyMs: {
      mean: Number((latencySamples.reduce((sum, value) => sum + value, 0) / count).toFixed(4)),
      p50: percentile(sortedLatency, 0.5),
      p99: percentile(sortedLatency, 0.99),
      p999: percentile(sortedLatency, 0.999),
      max: sortedLatency[sortedLatency.length - 1]
    },
    byNamespace
  };
}
