import { readFile } from "node:fs/promises";
import { AuthorityZkEngine } from "./safe-engine.js";

export async function loadEventScript(filePath) {
  const text = await readFile(filePath, "utf8");
  if (filePath.endsWith(".jsonl")) {
    return text
      .split(/\r?\n/)
      .filter((line) => line.trim().length > 0)
      .map((line) => JSON.parse(line));
  }
  const parsed = JSON.parse(text);
  if (Array.isArray(parsed)) {
    return parsed;
  }
  if (Array.isArray(parsed.events)) {
    return parsed.events;
  }
  throw new Error(`Unsupported event script format: ${filePath}`);
}

export function replayEventScript(events, options = {}) {
  const engine = new AuthorityZkEngine(options.engineOptions ?? {});
  const outcomes = events.map((event) => {
    try {
      return { event, result: engine.processEvent(event) };
    } catch (error) {
      return { event, error: { name: error.name, code: error.code ?? null, message: error.message } };
    }
  });
  return { engine, outcomes };
}
