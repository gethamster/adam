// Real compiled WASM against local mock auth/Eve endpoints; never contacts a provider.
import { test, before, after } from 'node:test';
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { readFile } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import { chromium } from 'playwright';

const dist=fileURLToPath(new URL('../../dist/',import.meta.url));
let server,browser,origin,authStatus=200,authSubject="alice",authDelay=0,authRequired=true,loginMethod="google-oidc",requests=[],openStreams=[],forbidden=false,holdStream=false,closedStreams=0,manualStream=false,currentStream;
const csrf='mock-csrf';
const json=(res,status,value)=>{res.writeHead(status,{'content-type':'application/json'});res.end(JSON.stringify(value));};
const events=[
 {type:'turn.started',data:{sequence:1,turnId:'t1'},meta:{at:'a',deliveryIds:['d1']}},
 {type:'message.completed',data:{finishReason:'stop',message:'Hello from Adam',sequence:2,stepIndex:0,turnId:'t1'},meta:{at:'b',deliveryIds:['d1']}},
 {type:'session.completed',meta:{at:'c',deliveryIds:['d1']}}
];
before(async()=>{
 server=createServer(async(req,res)=>{
  const url=new URL(req.url,'http://localhost'),path=url.pathname;
  if(path.startsWith('/browser/'))return json(res,404,{error:'unsupported'});
  if(path==='/auth/session'){
   const status=authStatus;
   await new Promise(resolve=>setTimeout(resolve,authDelay));
   return json(res,status,status===200?{subject:authSubject,csrf_token:csrf}:{});
  }
  if(path==='/auth/logout'){
   requests.push({path,csrf:req.headers['x-adam-csrf'],origin:req.headers.origin});
   authStatus=403; return json(res,200,{});
  }
  if(path.startsWith('/eve/')){
   requests.push({path,method:req.method,csrf:req.headers['x-adam-csrf']});
   if(forbidden)return json(res,403,{error:'Session access denied.'});
   if(path.endsWith('/stream')){
    const replay=manualStream?[]:holdStream?events.slice(0,1):events,bounded=url.searchParams.get('includeTailIndex')==='1',start=Number(url.searchParams.get('startIndex')??0);
    const headers={'content-type':'application/x-ndjson','x-eve-stream-version':'25'};if(bounded)headers['x-eve-stream-tail-index']=String(replay.length-1);
    res.writeHead(200,headers);
    currentStream=res;
    for(const event of replay.slice(Math.max(0,start)))res.write(JSON.stringify(event)+'\n');if(bounded)res.end();
    res.on("close",()=>closedStreams++);openStreams.push(res); return;
   }
   if(path.endsWith('/cancel'))return json(res,200,{ok:true,sessionId:'s1',status:'cancelling'});
   if(path==='/eve/v1/session')return json(res,202,{ok:true,sessionId:'s1',status:'accepted'});
   return json(res,202,{ok:true,sessionId:'s1',status:'accepted',deliveryId:'d1'});
  }
  const asset=path.startsWith('/assets/')?path.slice('/assets/'.length):'index.html';
  if(asset.includes('/')||asset.includes('..')){res.writeHead(404);return res.end();}
  try{
   let bytes=await readFile(dist+asset);
   if(asset==='index.html'&&authRequired)bytes=Buffer.from(bytes.toString().replace('</head>',`<meta id="adam-browser-auth" content="required"${loginMethod===null?'':` data-login-method="${loginMethod}"`}></head>`));
   const type=asset.endsWith('.wasm')?'application/wasm':asset.endsWith('.js')?'text/javascript':asset.endsWith('.css')?'text/css':'text/html';
   res.writeHead(200,{'content-type':type});res.end(bytes);
  }catch {res.writeHead(404);res.end();}
 });
 await new Promise(resolve=>server.listen(0,'127.0.0.1',resolve));
 origin=`http://127.0.0.1:${server.address().port}`;
 browser=await chromium.launch({headless:true});
});
after(async()=>{for(const res of openStreams)res.end();await browser?.close();await new Promise(resolve=>server.close(resolve));});
async function page(path='/'){
 requests=[];authStatus=200;authSubject="alice";authDelay=0;authRequired=true;loginMethod="google-oidc";forbidden=false;holdStream=false;closedStreams=0;manualStream=false;currentStream=null;
 const context=await browser.newContext();
 if(process.env.DEBUG_BROWSER)await context.addInitScript(()=>{Error.stackTraceLimit=40;});
 // Catch accidental Google navigation or other network traffic in these tests.
 await context.route('**/*',route=>route.request().url().startsWith(origin+'/')?route.continue():route.abort());
 const page=await context.newPage(); const errors=[];page.on('pageerror',error=>errors.push(error.message));
 if(process.env.DEBUG_BROWSER)page.on('console',message=>console.log(message.text()));
 await page.goto(origin+path);await page.locator("textarea").waitFor();return {page,context,errors};
}
async function contains(page,text){await page.getByText(text,{exact:true}).waitFor();}

async function startManualStream(p){
 manualStream=true;
 await p.locator('textarea').fill('Stream a reply');await p.getByText('Send',{exact:true}).click();
 for(let attempt=0;!currentStream&&attempt<100;attempt++)await new Promise(resolve=>setTimeout(resolve,10));
 assert.ok(currentStream,'the chat must attach its NDJSON stream');
 streamEvent('turn.started',{sequence:1,turnId:'t1'});
 streamEvent('step.started',{modelId:'mock',sequence:2,stepIndex:0,turnId:'t1'});
 await p.locator('.message-assistant').waitFor({state:'attached',timeout:5000});
 await p.evaluate(()=>{window.assistantRow=document.querySelector('.message-assistant');});
}
function streamEvent(type,data){currentStream.write(JSON.stringify({type,data,meta:{at:'test',deliveryIds:['d1']}})+'\n');}

test('an existing assistant row reacts to delayed text and reasoning chunks',async()=>{
 const {page:p,context,errors}=await page();
 try{
  await startManualStream(p);
  streamEvent('reasoning.appended',{reasoningDelta:'Thinking aloud',sequence:3,stepIndex:0,turnId:'t1'});
  await contains(p,'Thinking aloud');
  streamEvent('message.appended',{messageDelta:'ADAM_',sequence:4,stepIndex:0,turnId:'t1'});
  await contains(p,'ADAM_');
  await p.evaluate(()=>{window.textPart=document.querySelector('.message-assistant .part-text');});
  streamEvent('message.appended',{messageDelta:'SMOKE_OK',sequence:5,stepIndex:0,turnId:'t1'});
  await contains(p,'ADAM_SMOKE_OK');
  streamEvent('reasoning.completed',{reasoning:'Thinking complete',sequence:6,stepIndex:0,turnId:'t1'});
  await p.getByText('Thinking complete',{exact:true}).waitFor({state:'attached'});
  assert.equal(await p.locator('.part-reasoning').getAttribute('open'),null);
  streamEvent('message.completed',{finishReason:'stop',message:'ADAM_FINAL_OK',sequence:7,stepIndex:0,turnId:'t1'});
  await contains(p,'ADAM_FINAL_OK');
  streamEvent('session.completed');
  assert.equal(await p.locator('.message-assistant .part-text').count(),1);
  assert.ok(await p.evaluate(()=>window.assistantRow===document.querySelector('.message-assistant')));
  assert.ok(await p.evaluate(()=>window.textPart===document.querySelector('.message-assistant .part-text')));
  assert.deepEqual(errors,[]);
 }finally{await context.close();}
});

test('tool and authorization parts update without replacing their DOM rows',async()=>{
 const {page:p,context,errors}=await page();
 try{
  await startManualStream(p);
  streamEvent('actions.requested',{actions:[{callId:'tool1',input:{query:'test'},kind:'tool-call',toolName:'lookup'}],sequence:3,stepIndex:0,turnId:'t1'});
  await contains(p,'lookup — ready');
  await p.locator('.part-tool summary').click();
  await p.evaluate(()=>{window.toolRow=document.querySelector('.part-tool');});
  streamEvent('action.result',{result:{callId:'tool1',kind:'tool-result',output:'Found it',toolName:'lookup'},status:'completed',sequence:4,stepIndex:0,turnId:'t1'});
  await contains(p,'lookup — done');
  assert.match(await p.locator('.tool-output').textContent(),/Found it/);
  assert.ok(await p.evaluate(()=>window.toolRow===document.querySelector('.part-tool')));
  streamEvent('authorization.required',{authorization:{displayName:'Notion',url:origin+'/authorize'},description:'Connect account',name:'notion',sequence:5,stepIndex:0,turnId:'t1',webhookUrl:origin+'/callback'});
  await contains(p,'Connect Notion');
  await p.evaluate(()=>{window.authRow=document.querySelector('.part-authorization');});
  streamEvent('authorization.completed',{name:'notion',outcome:'authorized',sequence:6,stepIndex:0,turnId:'t1'});
  await contains(p,'Notion connected');
  assert.equal(await p.locator('.authorization-link').count(),0);
  assert.ok(await p.evaluate(()=>window.authRow===document.querySelector('.part-authorization')));
  assert.deepEqual(errors,[]);
 }finally{await context.close();}
});

test('input request drafts survive sibling updates and react to submitted responses',async()=>{
 const {page:p,context,errors}=await page();
 try{
  await startManualStream(p);
  streamEvent('input.requested',{requests:[{action:{callId:'q1',input:{prompt:'Which environment?'},kind:'tool-call',toolName:'ask_question'},allowFreeform:true,display:'text',kind:'question',prompt:'Which environment?',requestId:'q1'}],sequence:3,stepIndex:0,turnId:'t1'});
  streamEvent('session.waiting',{continuationToken:'s1',wait:'next-user-message'});
  await contains(p,'Which environment?');
  const input=p.locator('.input-request-freeform input');
  await input.fill('production');
  await p.evaluate(()=>{window.questionInput=document.querySelector('.input-request-freeform input');});
  streamEvent('message.appended',{messageDelta:'Additional context',sequence:4,stepIndex:0,turnId:'t1'});
  await contains(p,'Additional context');
  assert.equal(await input.inputValue(),'production');
  assert.ok(await p.evaluate(()=>window.questionInput===document.querySelector('.input-request-freeform input')));
  streamEvent('session.waiting',{continuationToken:'s1',wait:'next-user-message'});
  await p.waitForFunction(()=>!document.querySelector('.input-request-freeform input').disabled);
  await input.focus();
  assert.ok(await p.evaluate(()=>document.activeElement===window.questionInput));
  currentStream.write([
   {type:'message.appended',data:{messageDelta:' remains available',sequence:5,stepIndex:0,turnId:'t1'}},
   {type:'session.waiting',data:{continuationToken:'s1',wait:'next-user-message'}}
  ].map(event=>JSON.stringify({...event,meta:{at:'test',deliveryIds:['d1']}})+'\n').join(''));
  await contains(p,'Additional context remains available');
  assert.ok(await p.evaluate(()=>window.questionInput===document.querySelector('.input-request-freeform input')&&document.activeElement===window.questionInput));
  await p.locator('.input-request-freeform button').click();
  await contains(p,'Responded: production');
  assert.equal(await p.locator('.input-request-freeform input').count(),0);
  assert.deepEqual(errors,[]);
 }finally{await context.close();}
});

const loginModes=[['local-token','Sign in to this installation'],['google-oidc','Sign in with Google'],['unknown-provider','Sign in'],[null,'Sign in']];
for (const [method,label] of loginModes) {
 for (const status of [401,403]) test(`signed-out HTTP ${status} uses ${method??'legacy'} login copy`,async()=>{
  const {page:p,context,errors}=await page();
  try{
   loginMethod=method;authStatus=status;authDelay=400;
   await p.reload();await contains(p,'Checking your session…');
   const link=p.getByRole('link',{name:label,exact:true});await link.waitFor({timeout:3000});
   assert.equal(await link.getAttribute('href'),'/auth/login');assert.equal(await p.locator('textarea').count(),0);
   assert.equal(requests.filter(r=>r.method==='POST').length,0);assert.deepEqual(errors,[]);
  }finally{await context.close();}
 });
 test(`logout and expiry preserve ${method??'legacy'} login copy and prevent replay`,async()=>{
  const {page:p,context,errors}=await page();
  try{
   loginMethod=method;await p.reload();await p.locator('textarea').waitFor();
   await p.getByText('Sign out',{exact:true}).click();
   const link=p.getByRole('link',{name:label,exact:true});await link.waitFor({timeout:3000});
   assert.equal(await link.getAttribute('href'),'/auth/login');
   const logout=requests.find(r=>r.path==='/auth/logout');assert.equal(logout.csrf,csrf);assert.equal(logout.origin,origin);
   authStatus=200;await p.reload();await p.locator('textarea').waitFor();
   await p.locator('textarea').fill('Do not replay');authStatus=403;
   const before=requests.length;await p.getByText('Send',{exact:true}).click();await link.waitFor({timeout:3000});
   assert.equal(await link.getAttribute('href'),'/auth/login');assert.equal(await p.locator('textarea').count(),0);
   assert.equal(requests.length,before);assert.deepEqual(errors,[]);
  }finally{await context.close();}
 });
}
test('unavailable session offers retry without claiming sign-out',async()=>{
 const {page:p,context}=await page();authStatus=503;await p.reload();
 await contains(p,'Adam cannot check your session right now.');assert.equal(await p.getByText('Sign in with Google').count(),0);
 authStatus=200;await p.getByText('Try again',{exact:true}).click();await p.locator('textarea').waitFor();await context.close();
});
test('real chat send includes CSRF and displays streamed reply; logout removes chat',async()=>{
 const {page:p,context,errors}=await page();await p.locator('textarea').fill('Hello');await p.getByText('Send',{exact:true}).click();
 await contains(p,'Hello from Adam');
 assert.ok(requests.some(r=>r.method==='POST'&&r.csrf===csrf));
 await p.getByText('Sign out',{exact:true}).click();await contains(p,'Sign in with Google');
 assert.equal(await p.locator('textarea').count(),0);
 const logout=requests.find(r=>r.path==='/auth/logout');assert.equal(logout.csrf,csrf);assert.equal(logout.origin,origin);
 assert.deepEqual(errors,[]);await context.close();
});
test('expiry before a send prevents the mutation and clears the composer without replay',async()=>{
 const {page:p,context,errors}=await page();await p.locator('textarea').fill('Do not replay');authStatus=403;
 await p.getByText('Send',{exact:true}).click();await contains(p,'Sign in with Google');
 assert.equal(requests.filter(r=>r.method==='POST').length,0);assert.deepEqual(errors,[]);await context.close();
});
test('focus expiry closes an active stream and forgets messages',async()=>{
 const {page:p,context,errors}=await page();await p.locator('textarea').fill('Hello');await p.getByText('Send',{exact:true}).click();
 await contains(p,'Hello from Adam');authStatus=403;await p.evaluate(()=>window.dispatchEvent(new Event('focus')));
 await contains(p,'Sign in with Google');assert.equal(await p.getByText('Hello from Adam',{exact:true}).count(),0);
 await p.waitForFunction(()=>document.querySelector('textarea')===null);
 await new Promise(resolve=>setTimeout(resolve,100));assert.ok(closedStreams>0);
 assert.deepEqual(errors,[]);await context.close();
});
test('an unauthorized session link remains an access error for a signed-in user',async()=>{
 const {page:p,context,errors}=await page();forbidden=true;await p.goto(origin+'/s/other-user');
 await contains(p,'Request failed');assert.equal(await p.getByText('Sign in with Google').count(),0);
 assert.deepEqual(errors,[]);await context.close();
});
test('standalone framework UI keeps its anonymous behavior',async()=>{
 const {page:p,context,errors}=await page();authRequired=false;authStatus=403;await p.reload();
 await p.locator('textarea').waitFor();assert.equal(await p.getByText('Sign out',{exact:true}).count(),0);
 assert.deepEqual(errors,[]);await context.close();
});

test('Stop sends a CSRF-protected cancellation during streaming',async()=>{
 const {page:p,context,errors}=await page();holdStream=true;
 await p.locator('textarea').fill('Hello');await p.getByText('Send',{exact:true}).click();
 await p.getByText('Stop',{exact:true}).click();
 for(let attempt=0;!requests.some(r=>r.path.endsWith('/cancel')&&r.csrf===csrf)&&attempt<100;attempt++)await new Promise(resolve=>setTimeout(resolve,50));
 assert.ok(requests.some(r=>r.path.endsWith('/cancel')&&r.csrf===csrf));
 assert.deepEqual(errors,[]);await context.close();
});

test('checking a still-valid session preserves the conversation',async()=>{
 const {page:p,context,errors}=await page();await p.locator('textarea').fill('Hello');await p.getByText('Send',{exact:true}).click();
 await contains(p,'Hello from Adam');await p.evaluate(()=>window.dispatchEvent(new Event('focus')));
 await new Promise(resolve=>setTimeout(resolve,100));await contains(p,'Hello from Adam');
 assert.deepEqual(errors,[]);await context.close();
});

test('changing the signed-in person clears old chat and never submits its draft',async()=>{
 const {page:p,context,errors}=await page();await p.locator('textarea').fill('Hello');await p.getByText('Send',{exact:true}).click();
 await contains(p,'Hello from Adam');const posts=requests.filter(r=>r.method==='POST').length;
 await p.locator('textarea').fill('Alice draft');authSubject='bob';forbidden=true;
 await p.getByText('Send',{exact:true}).click();await contains(p,'Request failed');
 assert.equal(requests.filter(r=>r.method==='POST').length,posts);
 assert.equal(await p.getByText('Hello from Adam',{exact:true}).count(),0);
 assert.deepEqual(errors,[]);await context.close();
});

test('healthy focus check for another person detaches the old stream and clears drafted input',async()=>{
 const {page:p,context,errors}=await page();await p.locator('textarea').fill('Hello');await p.getByText('Send',{exact:true}).click();
 await contains(p,'Hello from Adam');await p.locator('textarea').fill('Alice unsent draft');
 authSubject='bob';forbidden=true;await p.evaluate(()=>window.dispatchEvent(new Event('focus')));
 await contains(p,'Request failed');assert.equal(await p.locator('textarea').inputValue(),'');
 assert.equal(await p.getByText('Hello from Adam',{exact:true}).count(),0);
 await new Promise(resolve=>setTimeout(resolve,100));assert.ok(closedStreams>0);
 assert.deepEqual(errors,[]);await context.close();
});

test('legacy and standalone chat keep one column and a visible composer',async()=>{
 const {page:p,context,errors}=await page();try{
  const viewport={width:1024,height:600};await p.setViewportSize(viewport);await p.reload();await p.locator('.composer textarea').waitFor();
  for(const mode of ['legacy','standalone']){
   if(mode==='standalone'){authRequired=false;await p.reload();await p.locator('.composer textarea').waitFor();}
   assert.equal(await p.locator('.chat-workspace').evaluate(element=>getComputedStyle(element).gridTemplateColumns.trim().split(/\s+/).length),1);
   assert.equal(await p.locator('.run-panel').count(),0);const chat=await p.locator('.agent-chat').boundingBox(),composer=await p.locator('.composer').boundingBox();
   assert.ok(chat.width>=700,JSON.stringify({mode,chat}));assert.ok(composer.y+composer.height<=viewport.height+1,JSON.stringify({mode,composer}));
  }
  assert.deepEqual(errors,[]);
 }finally{await context.close();}
});
