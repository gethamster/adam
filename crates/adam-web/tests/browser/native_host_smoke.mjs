// Exercises the real native host router and embedded WASM against a local Runs mock.
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { once } from 'node:events';
import { chromium } from 'playwright';
const root=fileURLToPath(new URL('../../../../',import.meta.url));
const binary=process.argv[2]??root+'target/debug/branch-agent';
const project={tenant_id:'fixture-tenant',project_id:'fixture-project',display_name:'Receipt fixture',permissions:{submit:true,feedback:true,accept:true,release:true}};
const privateRequests=[],associations=new Map();
const runs=createServer(async(req,res)=>{
 assert.equal(req.headers.authorization,'Bearer '+ 'x'.repeat(32));
 const chunks=[];for await(const chunk of req)chunks.push(chunk);const body=JSON.parse(Buffer.concat(chunks).toString());privateRequests.push({path:req.url,body});
 let reply;
 if(req.url==='/internal/browser/session')reply={subject:'alice',csrf_token:'mock-csrf'};
 else if(req.url==='/internal/browser/delivery/projects')reply={projects:[project]};
 else if(req.url==='/internal/browser/delivery/chatclaim'){
  assert.equal(body.method,'POST');assert.equal(body.csrf_token,'mock-csrf');assert.equal(body.data.tenant_id,project.tenant_id);assert.equal(body.data.project_id,project.project_id);reply={ok:true};
 }else if(req.url==='/internal/browser/delivery/context'){
  assert.equal(body.method,'POST');assert.equal(body.csrf_token,'mock-csrf');assert.equal(body.data.tenant_id,project.tenant_id);assert.equal(body.data.project_id,project.project_id);
  const association={session_id:body.session_id,tenant_id:project.tenant_id,project_id:project.project_id};associations.set(body.session_id,association);reply={association,permissions:project.permissions,run:null,operations:[]};
 }else if(req.url==='/internal/browser/delivery/snapshot'){
  assert.ok(associations.has(body.session_id),JSON.stringify({body,known:[...associations.keys()]}));reply={association:associations.get(body.session_id),permissions:project.permissions,run:null,operations:[]};
 }
 else throw new Error('Unexpected private fixture request: '+req.url);
 res.writeHead(200,{'content-type':'application/json'});
 res.end(JSON.stringify(reply));
});
await new Promise(resolve=>runs.listen(0,'127.0.0.1',resolve));
const reserved=createServer();await new Promise(resolve=>reserved.listen(0,'127.0.0.1',resolve));
const port=reserved.address().port;await new Promise(resolve=>reserved.close(resolve));
const origin=`http://127.0.0.1:${port}`;
const child=spawn(binary,['serve','--bind',`127.0.0.1:${port}`],{
 cwd:root,
 // Explicit fixture model; no credentials are inherited and external HTTP is blocked.
 env:{PATH:process.env.PATH,TMPDIR:process.env.TMPDIR??'/tmp',NODE_ENV:'test',EVE_MOCK_AUTHORED_MODELS:'1',HTTP_PROXY:'http://127.0.0.1:1',HTTPS_PROXY:'http://127.0.0.1:1',ALL_PROXY:'http://127.0.0.1:1',NO_PROXY:'127.0.0.1,localhost',ADAM_BROWSER_PUBLIC_ORIGIN:'https://adam.example.invalid',ADAM_STORE:'memory',ADAM_SWEEP_INTERVAL_MS:'off',ADAM_APP_ROOT:root+'examples/branch-agent',ADAM_RUNS_API_URL:`http://127.0.0.1:${runs.address().port}`,ADAM_RUNS_AGENT_TOKEN:'x'.repeat(32),ADAM_RUNS_GRANTS_JSON:JSON.stringify([{subject:'alice',tenant_id:project.tenant_id,project_id:project.project_id,roles:['contributor','approver','release']}])},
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
 const html=await response.text();assert.match(html,/id="adam-browser-auth" content="required" data-login-method="google-oidc"/);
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
 await context.addCookies([{name:'adam_session',value:'isolated-fixture-cookie',url:origin}]);
 await context.route('**/*',route=>route.request().url().startsWith(origin+'/')?route.continue():route.abort());
 const page=await context.newPage();const statuses=[];page.on('response',r=>statuses.push([new URL(r.url()).pathname,r.status()]));const errors=[];page.on('pageerror',error=>errors.push(error.message));
 await page.goto(origin+'/');try{await page.locator('textarea').waitFor({timeout:10000});}catch{throw new Error(JSON.stringify({body:await page.locator('body').innerText(),errors,statuses}));}
 assert.equal(await page.getByText('Sign out',{exact:true}).count(),1);assert.deepEqual(errors,[]);
 await page.getByLabel('Message',{exact:true}).fill('Hello receipt fixture');
 const created=page.waitForResponse(response=>new URL(response.url()).pathname==='/eve/v1/session'&&response.request().method()==='POST');
 const bound=page.waitForResponse(response=>new URL(response.url()).pathname.startsWith('/browser/v1/sessions/')&&response.request().method()==='POST'&&response.status()===200);
 await page.getByRole('button',{name:'Send',exact:true}).click();const response202=await created,receipt=await response202.json(),request=response202.request().postDataJSON();
 assert.equal(response202.status(),202);assert.equal(receipt.ok,true);assert.equal(receipt.status,'accepted');assert.ok(receipt.sessionId);assert.equal(receipt.operationId,request.operationId);assert.equal('deliveryId' in receipt,false);
 await page.waitForURL(origin+'/s/'+receipt.sessionId,{timeout:10000});
 try{await page.getByText('Bootstrap reply [Instructions (instructions)]: Hello receipt fixture',{exact:true}).waitFor({timeout:10000});}catch{throw new Error(JSON.stringify({body:await page.locator('body').innerText(),errors,statuses,logs:logs.slice(-4000)}));}
 assert.equal((await (await bound).json()).association.session_id,receipt.sessionId);
 assert.equal(await page.locator('.chat-error').count(),0);assert.equal(await page.getByRole('button',{name:'Retry message'}).count(),0);assert.equal(await page.getByLabel('Project').isDisabled(),true);
 assert.equal(await page.evaluate(()=>Object.keys(localStorage).filter(key=>key.startsWith('adam.chat.')).length),0);
 await page.reload();await page.getByText('Bootstrap reply [Instructions (instructions)]: Hello receipt fixture',{exact:true}).waitFor({timeout:10000});assert.equal(await page.getByLabel('Project').inputValue(),project.tenant_id+':'+project.project_id);assert.equal(await page.locator('.chat-error').count(),0);
 assert.ok(privateRequests.some(request=>request.path==='/internal/browser/delivery/snapshot'&&request.body.session_id===receipt.sessionId));assert.deepEqual(errors,[]);
 await context.close();
 console.log('Native host smoke passed: router/assets, real creation receipt confirmation, session/project association and reload with isolated Runs and fixture model.');
}finally{
 await browser?.close();child.kill('SIGTERM');
 await Promise.race([once(child,'exit'),new Promise(resolve=>setTimeout(resolve,5000))]);
 if(child.exitCode===null)child.kill('SIGKILL');
 await new Promise(resolve=>runs.close(resolve));
}
