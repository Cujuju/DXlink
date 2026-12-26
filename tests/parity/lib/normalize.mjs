const MS_PATTERN = /\b\d+(?:\.\d+)?\s*(?:ms|milliseconds?)\b/gi;

function normalizeString(value, key) {
  if (key === 'message' || key === 'reason') {
    return value.replace(MS_PATTERN, '<ms>');
  }
  return value;
}

export function normalizeValue(value, key = null) {
  if (value === null || value === undefined) return null;
  if (typeof value === 'number') {
    return Number.isNaN(value) ? null : value;
  }
  if (typeof value === 'string') {
    return normalizeString(value, key);
  }
  if (typeof value !== 'object') return value;
  if (Array.isArray(value)) {
    return value.map((item) => normalizeValue(item));
  }
  const isSetupFrame = value.type === 'SETUP';
  const out = {};
  for (const k of Object.keys(value).sort()) {
    const v = value[k];
    if (v === undefined) continue;
    if (k === 'clientVersion' && typeof v === 'string') {
      out[k] = '<version>';
    } else if (isSetupFrame && k === 'version' && typeof v === 'string') {
      out[k] = '<version>';
    } else {
      out[k] = normalizeValue(v, k);
    }
  }
  return out;
}

export function normalizeTrace(trace) {
  return normalizeValue(trace);
}

export function formatDiff(expected, actual) {
  const expLines = JSON.stringify(expected, null, 2).split('\n');
  const actLines = JSON.stringify(actual, null, 2).split('\n');
  const max = Math.max(expLines.length, actLines.length);
  const diff = [];
  let shown = 0;
  for (let i = 0; i < max; i++) {
    const e = expLines[i];
    const a = actLines[i];
    if (e !== a) {
      if (shown === 0) {
        const start = Math.max(0, i - 2);
        for (let j = start; j < i; j++) {
          diff.push(`  ${j + 1}: ${expLines[j]}`);
        }
      }
      if (e !== undefined) diff.push(`- ${i + 1}: ${e}`);
      if (a !== undefined) diff.push(`+ ${i + 1}: ${a}`);
      shown++;
      if (shown >= 30) {
        diff.push('... (diff truncated)');
        break;
      }
    }
  }
  return diff.join('\n');
}
