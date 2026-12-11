#!/usr/bin/env node
import { runAcceptance, buildAcceptanceReport } from "./src/acceptance.js";
import { loadEventScript, replayEventScript } from "./src/loader.js";
import { runNormalLoad } from "./src/performance.js";
import { verifySafeCampaign } from "./src/verify.js";
import { runCampaign } from "./src/scenario.js";

function parseArgs(argv) {
  const positional = [];
  const flags = new Set();
  const values = new Map();
  for (let index = 0; index < argv.length; index += 1) {
    const arg = argv[index];
    if (arg.startsWith("--")) {
      const key = arg.slice(2);
      if (key === "quick" || key === "strict") {
        flags.add(key);
      } else if (index + 1 < argv.length && !argv[index + 1].startsWith("--")) {
        values.set(key, argv[index + 1]);
        index += 1;
      } else {
        flags.add(key);
      }
    } else {
      positional.push(arg);
    }
  }
  return { positional, flags, values };
}

function printSummary(report) {
  const passed = report.checks.filter((check) => check.pass).length;
  console.log(JSON.stringify({
    pass: report.pass,
    checks: `${passed}/${report.checks.length}`,
    handoffMs: report.gates.handoffDurationMs,
    normalSuccessRate: report.gates.normalSuccessRate,
    normalRequests: report.gates.normalRequests,
    negativeFaultClasses: report.negativeControl.observedCodes.length,
    memoryViolations: Object.values(report.resourceStats).filter(
      (stats) => stats.peakEntries > stats.maxEntries || stats.peakBytes > stats.maxBytes
    ).length,
    output: report.output ?? null
  }, null, 2));
}

async function main() {
  const [command, ...rest] = process.argv.slice(2);
  const args = parseArgs(rest);

  if (command === "demo") {
    const campaign = runCampaign({ quick: true });
    console.log(JSON.stringify(buildAcceptanceReport(campaign), null, 2));
    return;
  }

  if (command === "acceptance") {
    const output = args.values.get("output") ?? "artifacts/zookeeper-authority-acceptance.json";
    const { report } = await runAcceptance({ quick: args.flags.has("quick"), output });
    report.output = output;
    printSummary(report);
    if (!report.pass) {
      process.exitCode = 1;
    }
    return;
  }

  if (command === "validate") {
    const file = args.positional[0];
    if (!file) {
      console.error("Usage: node validate.js validate <events.json> [--strict]");
      process.exit(2);
    }
    const events = await loadEventScript(file);
    const { engine, outcomes } = replayEventScript(events);
    const load = runNormalLoad(engine, { count: Number(args.values.get("load-count") ?? 500), seed: 81975 });
    const verification = verifySafeCampaign(engine, { events, outcomes, load });
    const result = {
      file,
      events: events.length,
      pass: verification.pass && load.pass,
      checks: verification.checks,
      load: { count: load.count, successRate: load.successRate },
      counters: engine.metrics,
      resources: engine.resourceStats()
    };
    console.log(JSON.stringify(result, null, 2));
    if (args.flags.has("strict") && !result.pass) {
      process.exitCode = 1;
    }
    return;
  }

  console.log(`ZooKeeper session/watch authority validator

Usage:
  node validate.js demo
  node validate.js acceptance [--quick] [--output artifacts/report.json]
  node validate.js validate examples/leader-failover.json --strict
`);
  if (command) {
    process.exitCode = 2;
  }
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
