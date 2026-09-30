// Production WASM against a local API fixture. No provider requests.
import {test,before,after} from 'node:test';
import assert from 'node:assert/strict';
import {createServer} from 'node:http';
import {readFile} from 'node:fs/promises';
import {fileURLToPath} from 'node:url';
import {chromium} from 'playwright';
const dist=fileURLToPath(new URL('../../dist/',import.meta.url));
let server,browser,origin,requests=[],snapshot,streams=[],dropFeedback=false,dropAfterFeedback=false,dropCreate=false,rejectAccept=false,authStatus=200;
const json=(r,s,v)=>{r.writeHead(s,{'content-type':'application/json'});r.end(JSON.stringify(v));};
const project={tenant_id:'t',project_id:'p',display_name:'Hello',permissions:{submit:true,feedback:true,accept:true,release:true}};
const fixture=()=>({association:{session_id:'s1',tenant_id:'t',project_id:'p',thread_id:'th1',brief_id:'b1',run_id:'r1'},permissions:project.permissions,main_head:'main1',acceptance:null,operations:[],run:{run_id:'r1',head_commit_sha:'a'.repeat(40),validated_sha:'a'.repeat(40),validation_id:'v1',state:'open',feedback:[],preview:{url:'/preview/r1',access_state:'ready',commit_sha:'a'.repeat(40),preview_id:'p1',artifact_digest:'sha256:123',stale:false}}});
before(async()=>{
 server=createServer(async(req,res)=>{
  const path=new URL(req.url,'http://localhost').pathname;
  if(path==='/auth/session')return json(res,authStatus,authStatus===200?{subject:'alice',csrf_token:'csrf'}:{});
  if(path==='/browser/v1/projects')return json(res,200,{projects:[project]});
  if(path.startsWith('/browser/v1/sessions/')){
   let chunks=[];for await(const chunk of req)chunks.push(chunk);const body=Buffer.concat(chunks).toString();const value=body?JSON.parse(body):null;
   requests.push({path,method:req.method,csrf:req.headers['x-adam-csrf'],body:value});
   if(path.endsWith('/feedback')){if(dropFeedback){dropFeedback=false;res.writeHead(200,{"content-type":"application/json"});res.end("{");return;}snapshot.operations.push({idempotency_key:value.idempotency_key,kind:path.split('/').at(-1),state:'succeeded'});snapshot.run.feedback=[{feedback_id:'f1',delivery_state:'pending'}];if(dropAfterFeedback){dropAfterFeedback=false;res.writeHead(200,{'content-type':'application/json'});res.end('{');return;}return json(res,202,{state:'pending'});}
   if(path.endsWith('/accept')){if(rejectAccept){rejectAccept=false;snapshot.operations.push({idempotency_key:value.idempotency_key,kind:'accept',state:'rejected',result:{status:409}});snapshot.run.head_commit_sha='b'.repeat(40);snapshot.run.preview.stale=true;return json(res,202,{state:'pending'});}snapshot.acceptance={...value};snapshot.operations.push({idempotency_key:value.idempotency_key,kind:path.split('/').at(-1),state:'succeeded'});return json(res,202,{state:'pending'});}
   if(path.endsWith('/promote')){snapshot.run.state='released';snapshot.run.release_id='rel1';snapshot.operations.push({idempotency_key:value.idempotency_key,kind:path.split('/').at(-1),state:'succeeded'});return json(res,202,{state:'pending'});}
   return json(res,200,snapshot);
  }
  if(path.startsWith('/eve/')){
   let body=null;if(req.method==='POST'){let chunks=[];for await(const chunk of req)chunks.push(chunk);const bytes=Buffer.concat(chunks).toString();body=bytes?JSON.parse(bytes):null;}requests.push({path,method:req.method,csrf:req.headers['x-adam-csrf'],tenant:req.headers['x-adam-tenant'],project:req.headers['x-adam-project'],operation:req.headers['x-adam-operation'],body});if(path==='/eve/v1/session'&&dropCreate){dropCreate=false;res.writeHead(200,{'content-type':'application/json'});res.end('{');return;}
   if(path.endsWith('/stream')){
    res.writeHead(200,{'content-type':'application/x-ndjson','x-eve-stream-version':'25'});streams.push(res);
    for(const e of [{type:'turn.started',data:{sequence:1,turnId:'t1'}},{type:'actions.requested',data:{actions:[{callId:'submit1',kind:'tool-call',toolName:'submit_run',input:{}}],sequence:2,stepIndex:0,turnId:'t1'}},{type:'action.result',data:{result:{callId:'submit1',kind:'tool-result',toolName:'submit_run',output:{run_id:'r1'}},status:'completed',sequence:3,stepIndex:0,turnId:'t1'}},{type:'message.completed',data:{finishReason:'stop',message:'Your change is underway.',sequence:4,stepIndex:0,turnId:'t1'}},{type:'session.completed'}])res.write(JSON.stringify({...e,meta:{at:'test',deliveryIds:['d1']}})+'\n');return;
   }return json(res,200,{sessionId:'s1',deliveryId:body?.deliveryId??'d1',operationId:body?.operationId});
  }
  const asset=path.startsWith('/assets/')?path.slice(8):'index.html';if(asset.includes('/')||asset.includes('..'))return json(res,404,{});
  try{let bytes=await readFile(dist+asset);if(asset==='index.html')bytes=Buffer.from(bytes.toString().replace('</head>','<meta id="adam-browser-auth" content="required"></head>'));res.writeHead(200,{'content-type':asset.endsWith('.wasm')?'application/wasm':asset.endsWith('.js')?'text/javascript':asset.endsWith('.css')?'text/css':'text/html'});res.end(bytes);}catch{return json(res,404,{});}
 });await new Promise(r=>server.listen(0,'127.0.0.1',r));origin=`http://127.0.0.1:${server.address().port}`;browser=await chromium.launch({headless:true});
});
after(async()=>{for(const s of streams)s.end();await browser.close();await new Promise(r=>server.close(r));});
async function open(path='/'){
 snapshot=fixture();requests=[];dropFeedback=false;dropAfterFeedback=false;dropCreate=false;rejectAccept=false;authStatus=200;const context=await browser.newContext();await context.route('**/*',r=>r.request().url().startsWith(origin+'/')?r.continue():r.abort());
 const page=await context.newPage();const errors=[];page.on('pageerror',e=>errors.push(e.message));await page.goto(origin+path);await page.locator('.composer textarea').waitFor();return {page,context,errors};
}
async function send(p){await p.locator('.composer textarea').fill('Please change Hello.');await p.getByRole('button',{name:'Send',exact:true}).click();await p.getByText('Your change is underway.',{exact:true}).waitFor();await p.getByRole('link',{name:'Open preview'}).waitFor();}
test('project context and model submit_run drive separate acceptance and release',async()=>{
 const {page:p,context,errors}=await open();try{
  await send(p);assert.match(p.url(),/\/s\/s1$/);assert.equal(await p.getByLabel('Project').inputValue(),'t:p');assert.equal(await p.getByLabel('Project').isDisabled(),true);
  assert.ok(requests.some(r=>r.path==='/eve/v1/session'&&r.tenant==='t'&&r.project==='p'&&r.csrf==='csrf'&&r.operation));assert.equal(await p.getByRole('button',{name:'Release',exact:true}).isDisabled(),true);if(process.env.UI_SCREENSHOT)await p.screenshot({path:process.env.UI_SCREENSHOT,fullPage:true});
  await p.getByRole('button',{name:'Accept preview'}).click();await p.waitForFunction(()=>!Array.from(document.querySelectorAll('button')).find(b=>b.textContent==='Release').disabled);
  assert.equal(snapshot.run.state,'open');await p.getByRole('button',{name:'Release',exact:true}).click();await p.getByText('Released',{exact:true}).waitFor();
  const accept=requests.find(r=>r.path.endsWith('/accept'));const promote=requests.find(r=>r.path.endsWith('/promote'));assert.equal(accept.body.commit_sha,'a'.repeat(40));assert.equal(promote.body.acceptance_idempotency_key,accept.body.idempotency_key);assert.equal(promote.csrf,'csrf');assert.deepEqual(errors,[]);
 }finally{await context.close();}
});
test('reload restores server association; stale previews and pending feedback disable review',async()=>{
 const {page:p,context,errors}=await open('/s/s1');try{
  await p.getByRole('link',{name:'Open preview'}).waitFor();snapshot.run.preview.stale=true;await p.getByRole('button',{name:'Refresh status'}).click();await p.waitForFunction(()=>Array.from(document.querySelectorAll('button')).find(b=>b.textContent==='Accept preview').disabled);
  snapshot.run.preview.stale=false;snapshot.run.feedback=[{delivery_state:'pending'}];await p.reload();await p.locator('.run-panel').waitFor();assert.equal(await p.getByRole('button',{name:'Accept preview'}).isDisabled(),true);assert.equal(await p.getByRole('button',{name:'Release',exact:true}).isDisabled(),true);assert.equal(await p.getByLabel('Project').isDisabled(),true);assert.deepEqual(errors,[]);
 }finally{await context.close();}
});
test('lost feedback response retains exact identity and checkpoint across reload',async()=>{
 const {page:p,context,errors}=await open('/s/s1');try{
  await p.getByRole('link',{name:'Open preview'}).waitFor();await p.getByLabel('Feedback',{exact:true}).fill('Trim the name.');dropFeedback=true;await p.getByRole('button',{name:'Send feedback'}).click();await p.getByRole('button',{name:'Retry request'}).waitFor();for(let i=0;!requests.some(r=>r.path.endsWith('/feedback'))&&i<100;i++)await new Promise(r=>setTimeout(r,10));const first=requests.find(r=>r.path.endsWith('/feedback')).body;
  await p.reload();await p.getByRole('button',{name:'Retry request'}).waitFor();await p.getByRole('button',{name:'Retry request'}).click();await p.getByText('Your feedback is being delivered and the revision is in progress.',{exact:true}).waitFor();
  const attempts=requests.filter(r=>r.path.endsWith('/feedback'));assert.equal(attempts.length,2);assert.deepEqual(attempts[1].body,first);assert.equal(await p.getByRole('button',{name:'Accept preview'}).isDisabled(),true);assert.deepEqual(errors,[]);
 }finally{await context.close();}
});
test('lost successful feedback response reconciles its persisted receipt without redispatch',async()=>{
 const {page:p,context,errors}=await open('/s/s1');try{
  await p.getByRole('link',{name:'Open preview'}).waitFor();await p.getByLabel('Feedback',{exact:true}).fill('Improve it.');dropAfterFeedback=true;await p.getByRole('button',{name:'Send feedback'}).click();
  await p.getByRole('button',{name:'Retry request'}).waitFor();for(let i=0;!snapshot.operations.length&&i<100;i++)await new Promise(r=>setTimeout(r,10));
  await p.reload();await p.getByText('Your feedback is being delivered and the revision is in progress.',{exact:true}).waitFor();assert.equal(await p.getByRole('button',{name:'Retry request'}).count(),0);assert.equal(requests.filter(r=>r.path.endsWith('/feedback')).length,1);assert.deepEqual(errors,[]);
 }finally{await context.close();}
});
test('expiry before review prevents writes and removes the private workspace',async()=>{
 const {page:p,context,errors}=await open('/s/s1');try{
  await p.getByRole('link',{name:'Open preview'}).waitFor();authStatus=403;await p.getByRole('button',{name:'Accept preview'}).click();await p.getByRole('link',{name:'Sign in with Google'}).waitFor();assert.equal(requests.filter(r=>r.path.endsWith('/accept')).length,0);assert.equal(await p.locator('.run-panel').count(),0);assert.deepEqual(errors,[]);
 }finally{await context.close();}
});
test('unavailable browser storage preserves the message draft and prevents dispatch',async()=>{
 const {page:p,context,errors}=await open();try{
  await p.evaluate(()=>{Storage.prototype.setItem=function(){throw new DOMException('full','QuotaExceededError');};});await p.locator('.composer textarea').fill('Do not lose this request.');await p.getByRole('button',{name:'Send',exact:true}).click();await p.getByText('The request could not be saved. Free browser storage and retry.',{exact:true}).waitFor();assert.equal(await p.locator('.composer textarea').inputValue(),'Do not lose this request.');assert.equal(requests.filter(r=>r.path.startsWith('/eve/')&&r.method==='POST').length,0);assert.deepEqual(errors,[]);
 }finally{await context.close();}
});
test('pipeline holds show an actionable reason and prevent old preview acceptance',async()=>{
 const {page:p,context,errors}=await open('/s/s1');try{
  await p.getByRole('link',{name:'Open preview'}).waitFor();snapshot.pipeline={phase:'held',error:'Storage admission denied',commit_sha:'a'.repeat(40)};await p.getByRole('button',{name:'Refresh status'}).click();await p.getByText('Work is held: Storage admission denied. Continue the conversation to resolve it.',{exact:true}).waitFor();assert.equal(await p.getByRole('button',{name:'Accept preview'}).isDisabled(),true);assert.equal(await p.getByRole('button',{name:'Release',exact:true}).isDisabled(),true);assert.deepEqual(errors,[]);
 }finally{await context.close();}
});
test('lost initial chat result retries one saved operation after reload',async()=>{
 const {page:p,context,errors}=await open();try{
  dropCreate=true;await p.locator('.composer textarea').fill('Change Hello exactly once.');await p.getByRole('button',{name:'Send',exact:true}).click();await p.getByRole('button',{name:'Retry message'}).waitFor();
  for(let i=0;!requests.some(r=>r.path==='/eve/v1/session')&&i<100;i++)await new Promise(r=>setTimeout(r,10));const first=requests.find(r=>r.path==='/eve/v1/session');
  await p.reload();await p.getByRole('button',{name:'Retry message'}).waitFor();await p.getByRole('button',{name:'Retry message'}).click();await p.getByText('Your change is underway.',{exact:true}).waitFor();
  const attempts=requests.filter(r=>r.path==='/eve/v1/session');assert.equal(attempts.length,2);assert.deepEqual(attempts[1].body,first.body);assert.equal(attempts[1].body.operationId,first.operation);assert.deepEqual(errors,[]);
 }finally{await context.close();}
});
test('a conclusive stale acceptance rejection permits a fresh checkpoint decision',async()=>{
 const {page:p,context,errors}=await open('/s/s1');try{
  await p.getByRole('link',{name:'Open preview'}).waitFor();rejectAccept=true;await p.getByRole('button',{name:'Accept preview'}).click();
  await p.getByText('The preview changed before this request could complete. Review the current preview and try again.',{exact:true}).waitFor();
  assert.equal(await p.getByRole('button',{name:'Retry request'}).count(),0);assert.equal(await p.getByRole('button',{name:'Accept preview'}).isDisabled(),true);
  snapshot.run.validated_sha='b'.repeat(40);snapshot.run.validation_id='v2';snapshot.run.preview={...snapshot.run.preview,stale:false,commit_sha:'b'.repeat(40),preview_id:'p2',artifact_digest:'sha256:456'};
  await p.getByRole('button',{name:'Refresh status'}).click();await p.waitForFunction(()=>!Array.from(document.querySelectorAll('button')).find(b=>b.textContent==='Accept preview').disabled);
  await p.getByRole('button',{name:'Accept preview'}).click();await p.waitForFunction(()=>!Array.from(document.querySelectorAll('button')).find(b=>b.textContent==='Release').disabled);
  const attempts=requests.filter(r=>r.path.endsWith('/accept'));assert.equal(attempts.length,2);assert.notEqual(attempts[0].body.idempotency_key,attempts[1].body.idempotency_key);assert.equal(attempts[1].body.commit_sha,'b'.repeat(40));assert.equal(requests.filter(r=>r.path.endsWith('/promote')).length,0);assert.deepEqual(errors,[]);
 }finally{await context.close();}
});
