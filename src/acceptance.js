import { mkdir, writeFile } from "node:fs/promises";
import { dirname } from "node:path";
import { runCampaign } from "./scenario.js";

export function buildAcceptanceReport(campaign) {
  return {
    name: campaign.name,
    generatedAt: new Date().toISOString(),
    runtime: {
      node: process.version,
      platform: process.platform,
      arch: process.arch
    },
    pass: campaign.pass,
    quick: campaign.quick,
    gates: campaign.gates,
    checks: campaign.checks,
    negativeControl: {
      pass: campaign.negative.pass,
      observedCodes: campaign.negative.observedCodes,
      missingCodes: campaign.negative.missingCodes,
      details: campaign.negative.checks[0]?.details ?? null
    },
    normalLoad: campaign.load,
    resourceStats: campaign.resources,
    safeCounters: campaign.safe.metrics,
    timeline: campaign.events.map((event) => ({
      at: event.at,
      type: event.type,
      watchId: event.watchId ?? null,
      path: event.path ?? null,
      sessionId: event.sessionId ?? null,
      code: null
    }))
  };
}

export async function runAcceptance(options = {}) {
  const campaign = runCampaign({ quick: options.quick === true, loadCount: options.loadCount });
  const report = buildAcceptanceReport(campaign);
  if (options.output) {
    await mkdir(dirname(options.output), { recursive: true });
    await writeFile(options.output, `${JSON.stringify(report, null, 2)}\n`, "utf8");
  }
  return { report, campaign };
}
