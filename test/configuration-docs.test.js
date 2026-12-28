import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync, readdirSync } from 'node:fs';

const read = name => readFileSync(new URL('../' + name, import.meta.url), 'utf8');
const names = (text, pattern) => [...text.matchAll(pattern)].map(match => match[1]);
// Set by the service for the Python programs it starts; nobody configures them.
const INTERNAL = ['LINE_SOURCE_AUTHORITY', 'LINE_SOURCE_TOKEN', 'LINE_STATIC_EDF_DEADLINE_UNIX'];

test('docs/configuration.md lists every setting, and only settings that exist', () => {
  const code = ['src.js', ...readdirSync(new URL('../feeds', import.meta.url)).filter(name => /\.(mjs|py)$/.test(name)).map(name => 'feeds/' + name)]
    .map(read).join('\n');
  const compose = read('compose.yaml'), example = read('.env.example');
  const settings = new Set([
    ...names(compose, /\$\{([A-Z][A-Z0-9_]+)/g),
    ...names(example, /^#? ?([A-Z][A-Z0-9_]+)=/gm),
    ...names(code, /process\.env\.([A-Z][A-Z0-9_]+)/g),
    ...names(code, /numeric\('([A-Z][A-Z0-9_]+)'/g),
    ...names(code, /os\.environ(?:\.get\(|\[)'([A-Z][A-Z0-9_]+)'/g),
  ]);
  for (const name of INTERNAL) settings.delete(name);
  assert.ok(settings.size > 80);
  // Only the first column of each table: some cells list two related settings.
  const listed = names(read('docs/configuration.md'), /^\| (`[^|]+) \|/gm).flatMap(cell => names(cell, /`([A-Z][A-Z0-9_]+)`/g));
  assert.deepEqual([...settings].filter(name => !listed.includes(name)), [], 'missing from the index');
  assert.deepEqual(listed.filter(name => !settings.has(name)), [], 'not a setting');
  assert.deepEqual(listed.filter((name, i) => listed.indexOf(name) !== i), [], 'listed twice');
});
