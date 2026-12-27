import {test} from 'node:test';
import assert from 'node:assert/strict';
import {spawnSync} from 'node:child_process';
import {mkdtempSync,readFileSync,rmSync,writeFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import path from 'node:path';
import {fileURLToPath} from 'node:url';

const root=fileURLToPath(new URL('../',import.meta.url)),read=name=>readFileSync(root+name,'utf8');
const unique=list=>[...new Set(list)];
const source=read('src.js'),example=[...read('.env.example').matchAll(/^#? ?([A-Z][A-Z0-9_]+)=/gm)].map(m=>m[1]);
const used=unique([...[...source.matchAll(/numeric\('([A-Z0-9_]+)'/g),...source.matchAll(/process\.env\.([A-Z0-9_]+)/g)].map(m=>m[1]),...example]);
// The container always listens on every interface, on its fixed port, and keeps its
// data in the volume. The other two configure Compose: published address and volume.
const FIXED=['HOST','PORT','LINE_DATA_DIR'],OUTSIDE=['BIND_ADDRESS','LINE_DATA_MOUNT'];
const expected=used.filter(name=>![...FIXED,...OUTSIDE].includes(name));

test('each setting of the service and of .env.example reaches the container under its own name',()=>{
 const text=read('compose.yaml'),block=text.slice(text.indexOf('    environment:\n'),text.indexOf('    volumes:\n'));
 const passed=new Map([...block.matchAll(/^ {6}([A-Z0-9_]+): \$\{([A-Z0-9_]+)(?::?-([^}]*))?\}$/gm)].map(m=>[m[1],{from:m[2],fallback:m[3]}]));
 assert.ok(passed.size>50);
 assert.deepEqual(expected.filter(name=>passed.get(name)?.from!==name),[]);
 for(const name of OUTSIDE)assert.ok(text.includes('${'+name+':-'),name);
 // An omitted number is the same with and without Compose.
 const defaults=new Map([...source.matchAll(/numeric\('([A-Z0-9_]+)', ?(\d+)\)/g)].map(m=>[m[1],m[2]]));
 assert.deepEqual([...passed].filter(([name,{fallback}])=>fallback&&defaults.has(name)&&defaults.get(name)!==fallback),[]);
});

// "docker compose config" needs neither the daemon nor the network.
const available=spawnSync('docker',['compose','version'],{stdio:'ignore'}).status===0;
test('Compose resolves every setting to the value in .env',{skip:!available&&'needs docker compose'},()=>{
 const directory=mkdtempSync(path.join(tmpdir(),'compose-'));
 try{
  const file=path.join(directory,'.env'),env=Object.fromEntries(Object.entries(process.env).filter(([name])=>!used.includes(name)));
  const resolved=text=>{writeFileSync(file,text);
   const run=spawnSync('docker',['compose','--project-directory',directory,'--env-file',file,'-f',root+'compose.yaml','config','--format','json'],{env,encoding:'utf8'});
   assert.equal(run.status,0,run.stderr);return Object.values(JSON.parse(run.stdout).services)[0].environment;};
  const values=resolved(expected.map(name=>`${name}=check-${name}`).join('\n'));
  assert.deepEqual(expected.filter(name=>values[name]!==`check-${name}`),[]);
  const defaults=resolved('');
  assert.equal(defaults.LINE_MATCH_MIN_STOPS,'2');assert.equal(defaults.VEHICLE_RETENTION_MS,'90000');assert.equal(defaults.LINE_DEMAND_LINK_MODE,'disabled');
 }finally{rmSync(directory,{recursive:true,force:true});}
});
