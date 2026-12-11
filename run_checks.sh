#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

echo "== syntax check =="
find src -type f -name '*.js' -print0 | xargs -0 -n1 node --check
node --check validate.js

echo "== node test runner =="
node --test test/*.test.js

echo "== strict example replay =="
node validate.js validate examples/leader-failover.json --strict

echo "== quick deterministic acceptance =="
mkdir -p artifacts
node validate.js acceptance --quick --output artifacts/acceptance-quick.json
node validate.js demo > artifacts/demo-report.json

echo "== full deterministic acceptance =="
node validate.js acceptance --output artifacts/zookeeper-authority-acceptance.json

echo "== check acceptance artifacts =="
node --input-type=module - <<'NODE'
import { readFile } from "node:fs/promises";

for (const file of [
  "artifacts/acceptance-quick.json",
  "artifacts/zookeeper-authority-acceptance.json"
]) {
  const report = JSON.parse(await readFile(file, "utf8"));
  if (!report.pass) {
    throw new Error(`${file} is not passing`);
  }
  if (report.checks.some((check) => !check.pass)) {
    throw new Error(`${file} contains failed invariant checks`);
  }
  if (!report.negativeControl.pass) {
    throw new Error(`${file} negative control is incomplete`);
  }
  if (report.gates.normalSuccessRate < 0.999) {
    throw new Error(`${file} normal success rate below 99.9%`);
  }
  if (report.gates.handoffDurationMs > 3000) {
    throw new Error(`${file} leader handoff exceeds 3000 ms`);
  }
  const violations = Object.values(report.resourceStats).filter(
    (stats) => stats.peakEntries > stats.maxEntries || stats.peakBytes > stats.maxBytes
  );
  if (violations.length > 0) {
    throw new Error(`${file} exceeds memory limits: ${violations.map((item) => item.name).join(", ")}`);
  }
  console.log(
    `${file}: pass=${report.pass} invariants=${report.checks.filter((c) => c.pass).length}/${report.checks.length} ` +
    `handoff=${report.gates.handoffDurationMs}ms success=${(report.gates.normalSuccessRate * 100).toFixed(3)}% ` +
    `negativeFaults=${report.negativeControl.observedCodes.length}`
  );
}
NODE

echo "run_checks.sh passed"
