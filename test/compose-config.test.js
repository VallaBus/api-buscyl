import {test} from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';

const read=name=>readFileSync(new URL('../'+name,import.meta.url),'utf8');

test('Compose passes every setting of the service and of .env.example to the container',()=>{
 const passed=new Set([...read('compose.yaml').matchAll(/\b[A-Z][A-Z0-9]*(?:_[A-Z0-9]+)+\b/g)].map(m=>m[0]));
 const source=read('src.js');
 const used=[...source.matchAll(/numeric\('([A-Z0-9_]+)'/g),...source.matchAll(/process\.env\.([A-Z0-9_]+)/g),
  ...read('.env.example').matchAll(/^#? ?([A-Z][A-Z0-9_]+)=/gm)].map(m=>m[1]);
 // The container always listens on every interface and on its fixed port.
 const missing=[...new Set(used)].filter(name=>!['HOST','PORT'].includes(name)&&!passed.has(name));
 assert.deepEqual(missing,[]);
});

test('the configuration index documents every setting',()=>{
 const documented=new Set([...read('docs/configuration.md').matchAll(/`([A-Z][A-Z0-9_]+)`/g)].map(m=>m[1]));
 const names=[...read('compose.yaml').matchAll(/\$\{([A-Z][A-Z0-9_]+)/g),...read('src.js').matchAll(/numeric\('([A-Z0-9_]+)'/g),
  ...read('src.js').matchAll(/process\.env\.([A-Z0-9_]+)/g),...read('.env.example').matchAll(/^#? ?([A-Z][A-Z0-9_]+)=/gm)].map(m=>m[1]);
 assert.deepEqual([...new Set(names)].filter(name=>!documented.has(name)),[]);
});
