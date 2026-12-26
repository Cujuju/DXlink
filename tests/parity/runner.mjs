import fs from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { ClientDriver } from './lib/driver.mjs';
import { formatDiff, normalizeTrace } from './lib/normalize.mjs';
import { ScriptedServer } from './lib/server.mjs';

const DIR = path.dirname(fileURLToPath(import.meta.url));
const SCENARIOS_DIR = path.join(DIR, 'scenarios');
const GOLDEN_DIR = path.join(DIR, 'golden');
const MAX_CONCURRENCY = 16;

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function runScenario(scenario) {
  const server = new ScriptedServer(scenario.name, {
    keepalive: scenario.keepalive,
    refuseConnections: scenario.refuseConnections,
  });
  let driver = null;
  try {
    const url = await server.listen();
    driver = new ClientDriver(scenario.config ?? {}, url);

    for (let i = 0; i < scenario.steps.length; i++) {
      const step = scenario.steps[i];
      if ('client' in step) {
        driver.execute(step.client);
      } else if ('expect' in step) {
        await server.expectFrame(step.expect, i);
      } else if ('send' in step) {
        server.send(step.send, i);
      } else if ('sendRaw' in step) {
        server.sendRaw(step.sendRaw, i);
      } else if ('close' in step) {
        server.close(step.close);
      } else if ('terminate' in step) {
        server.terminate();
      } else if ('expectConnection' in step) {
        await server.expectConnection(i);
      } else if ('expectClosed' in step) {
        await server.expectClosed(i);
      } else if ('settle' in step) {
        await sleep(step.settle);
      } else if ('idle' in step) {
        await server.idle(step.idle, i);
      } else {
        throw new Error(`[${scenario.name}] step ${i}: unknown step ${JSON.stringify(step)}`);
      }
    }

    return normalizeTrace({
      frames: server.frames,
      client: driver.events,
    });
  } finally {
    if (driver) driver.destroy();
    await server.destroy();
  }
}

async function loadScenarios(filters) {
  const entries = (await fs.readdir(SCENARIOS_DIR))
    .filter((f) => f.endsWith('.json'))
    .sort();
  const list = [];
  for (const file of entries) {
    const base = file.slice(0, -5);
    if (filters.length > 0 && !filters.includes(base) && !filters.includes(file)) {
      continue;
    }
    const raw = await fs.readFile(path.join(SCENARIOS_DIR, file), 'utf8');
    const parsed = JSON.parse(raw);
    if (parsed.name !== base) {
      throw new Error(`Scenario file ${file} has name "${parsed.name}", expected "${base}"`);
    }
    list.push(parsed);
  }
  if (list.length === 0) {
    throw new Error('No scenarios matched');
  }
  return list;
}

async function runPool(items, limit, fn) {
  const results = new Array(items.length);
  let next = 0;
  async function worker() {
    while (next < items.length) {
      const idx = next++;
      results[idx] = await fn(items[idx]);
    }
  }
  const count = Math.min(limit, items.length);
  await Promise.all(Array.from({ length: count }, worker));
  return results;
}

async function main() {
  const args = process.argv.slice(2);
  let mode = 'check';
  const filters = [];
  for (const arg of args) {
    if (arg === '--record') mode = 'record';
    else if (arg === '--check') mode = 'check';
    else filters.push(arg);
  }

  const scenarios = await loadScenarios(filters);
  if (mode === 'record') {
    await fs.mkdir(GOLDEN_DIR, { recursive: true });
  }

  const started = Date.now();
  const outcomes = await runPool(scenarios, MAX_CONCURRENCY, async (scenario) => {
    try {
      const trace = await runScenario(scenario);
      const goldenPath = path.join(GOLDEN_DIR, `${scenario.name}.json`);
      const serialized = `${JSON.stringify(trace, null, 2)}\n`;
      if (mode === 'record') {
        await fs.writeFile(goldenPath, serialized, 'utf8');
        return { name: scenario.name, ok: true };
      }
      let goldenRaw;
      try {
        goldenRaw = await fs.readFile(goldenPath, 'utf8');
      } catch {
        return { name: scenario.name, ok: false, error: `Missing golden file: ${goldenPath}` };
      }
      const expected = JSON.parse(goldenRaw);
      if (JSON.stringify(expected) !== JSON.stringify(trace)) {
        return {
          name: scenario.name,
          ok: false,
          error: `Trace mismatch:\n${formatDiff(expected, trace)}`,
        };
      }
      return { name: scenario.name, ok: true };
    } catch (err) {
      return { name: scenario.name, ok: false, error: err?.message ?? String(err) };
    }
  });

  const failed = outcomes.filter((o) => !o.ok);
  const elapsed = ((Date.now() - started) / 1000).toFixed(2);
  for (const f of failed) {
    console.error(`FAIL ${f.name}\n${f.error}\n`);
  }
  console.log(
    `${mode.toUpperCase()}: ${outcomes.length - failed.length}/${outcomes.length} passed in ${elapsed}s`,
  );
  if (failed.length > 0) process.exit(1);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
