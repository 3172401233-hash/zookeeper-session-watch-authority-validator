import test from "node:test";
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import { dirname, join } from "node:path";
import { loadEventScript, replayEventScript } from "../src/loader.js";
import { runNormalLoad } from "../src/performance.js";
import { verifySafeCampaign } from "../src/verify.js";
import { CAMPAIGN_EVENTS } from "../src/scenario.js";

const root = join(dirname(fileURLToPath(import.meta.url)), "..");
const examplePath = join(root, "examples", "leader-failover.json");

test("checked-in example is an ordered replayable core script", async () => {
  const events = await loadEventScript(examplePath);
  assert.equal(events.length, 37);
  const times = events.map((event) => event.at);
  assert.deepEqual(times, [...times].sort((left, right) => left - right));
  const canonicalEvents = [...CAMPAIGN_EVENTS].sort((left, right) => left.at - right.at);
  assert.deepEqual(events, canonicalEvents);
  const { engine, outcomes } = replayEventScript(events);
  assert.equal(outcomes.some((outcome) => outcome.error), false);
  const load = runNormalLoad(engine, { count: 250, seed: 81975 });
  const verification = verifySafeCampaign(engine, { outcomes, load });
  assert.deepEqual(verification.checks.filter((check) => !check.pass).map((check) => check.id), []);
  assert.equal(load.successRate, 1);
});

test("validate CLI strict replay exits zero and reports passing checks", () => {
  const stdout = execFileSync(process.execPath, ["validate.js", "validate", examplePath, "--strict"], {
    cwd: root,
    encoding: "utf8",
    timeout: 30000
  });
  const report = JSON.parse(stdout);
  assert.equal(report.pass, true);
  assert.equal(report.events, 37);
  assert.equal(report.checks.length, 12);
  assert.deepEqual(report.checks.filter((check) => !check.pass), []);
});
