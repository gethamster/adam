// Exercises the real native host router and embedded WASM against a local Runs mock.
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { once } from 'node:events';
import { chromium } from 'playwright';
const root=fileURLToPath(new URL('../../../../',import.meta.url));
const binary=process.argv[2]??root+'target/debug/branch-agent';
const runs=createServer((req,res)=>{
 assert.equal(req.url,'/internal/browser/session');
 assert.equal(req.headers.authorization,'Bearer '+ 'x'.repeat(32));
 res.writeHead(200,{'content-type':'application/json'});
 res.end(JSON.stringify({subject:'alice',csrf_token:'mock-csrf'}));
});
await new Promise(resolve=>runs.listen(0,'127.0.0.1',resolve));
const reserved=createServer();await new Promise(resolve=>reserved.listen(0,'127.0.0.1',resolve));
const port=reserved.address().port;await new Promise(resolve=>reserved.close(resolve));
const origin=`http://127.0.0.1:${port}`;
const child=spawn(binary,['serve','--bind',`127.0.0.1:${port}`],{
 cwd:root,
 // No cloud/provider credentials, telemetry configuration, or provider calls.
 env:{PATH:process.env.PATH,TMPDIR:process.env.TMPDIR??'/tmp',ADAM_BROWSER_PUBLIC_ORIGIN:'https://adam.example.invalid',ADAM_STORE:'memory',ADAM_SWEEP_INTERVAL_MS:'off',ADAM_APP_ROOT:root+'examples/branch-agent',ADAM_RUNS_API_URL:`http://127.0.0.1:${runs.address().port}`,ADAM_RUNS_AGENT_TOKEN:'x'.repeat(32)},
 stdio:['ignore','pipe','pipe']
});
let logs='';child.stdout.on('data',chunk=>logs+=chunk);child.stderr.on('data',chunk=>logs+=chunk);
let browser;
try{
 let response;
 for(let i=0;i<120;i++){
  if(child.exitCode!==null)throw new Error(`Host exited before readiness: ${logs.slice(-2000)}`);
  try{response=await fetch(origin+'/');if(response.status===200)break;}catch{}
  await new Promise(resolve=>setTimeout(resolve,250));
 }
 assert.equal(response?.status,200,'native root should be ready');
 const html=await response.text();assert.match(html,/id="adam-browser-auth"/);
 assert.doesNotMatch(html,/Agent is up and accepting messages/);
 const js=html.match(/from '(\/assets\/[^']+\.js)'/)[1];
 const wasm=html.match(/module_or_path: '(\/assets\/[^']+\.wasm)'/)[1];
 const jsResponse=await fetch(origin+js);assert.equal(jsResponse.status,200);assert.match(jsResponse.headers.get('content-type'),/javascript/);
 const wasmResponse=await fetch(origin+wasm);assert.equal(wasmResponse.status,200);assert.equal(wasmResponse.headers.get('content-type'),'application/wasm');
 assert.deepEqual([...new Uint8Array(await wasmResponse.arrayBuffer()).slice(0,4)],[0,97,115,109]);
 for(const path of ['/s','/s/example-session']){
  const route=await fetch(origin+path);assert.equal(route.status,200);assert.match(await route.text(),/id="adam-browser-auth"/);
 }
 assert.equal((await fetch(origin+'/assets/does-not-exist.wasm')).status,404);
 browser=await chromium.launch({headless:true});const context=await browser.newContext();
 await context.route('**/*',route=>route.request().url().startsWith(origin+'/')?route.continue():route.abort());
 const page=await context.newPage();const statuses=[];page.on('response',r=>statuses.push([new URL(r.url()).pathname,r.status()]));const errors=[];page.on('pageerror',error=>errors.push(error.message));
 await page.goto(origin+'/');try{await page.locator('textarea').waitFor({timeout:10000});}catch{throw new Error(JSON.stringify({body:await page.locator('body').innerText(),errors,statuses}));}
 assert.equal(await page.getByText('Sign out',{exact:true}).count(),1);assert.deepEqual(errors,[]);
 await context.close();
 console.log('Native host smoke passed: authored home, /s routes, embedded JS/WASM MIME, and authenticated chat boot via mocked Runs.');
}finally{
 await browser?.close();child.kill('SIGTERM');
 await Promise.race([once(child,'exit'),new Promise(resolve=>setTimeout(resolve,5000))]);
 if(child.exitCode===null)child.kill('SIGKILL');
 await new Promise(resolve=>runs.close(resolve));
}
