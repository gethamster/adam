// Real compiled WASM against local mock auth/Eve endpoints; never contacts a provider.
import { test, before, after } from 'node:test';
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { readFile } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import { chromium } from 'playwright';

const dist=fileURLToPath(new URL('../../dist/',import.meta.url));
let server,browser,origin,authStatus=200,authSubject="alice",authDelay=0,authRequired=true,requests=[],openStreams=[],forbidden=false,holdStream=false,closedStreams=0;
const csrf='mock-csrf';
const json=(res,status,value)=>{res.writeHead(status,{'content-type':'application/json'});res.end(JSON.stringify(value));};
const events=[
 {type:'turn.started',data:{sequence:1,turnId:'t1'},meta:{at:'a',deliveryIds:['d1']}},
 {type:'message.completed',data:{finishReason:'stop',message:'Hello from Adam',sequence:2,stepIndex:0,turnId:'t1'},meta:{at:'b',deliveryIds:['d1']}},
 {type:'session.completed',meta:{at:'c',deliveryIds:['d1']}}
];
before(async()=>{
 server=createServer(async(req,res)=>{
  const path=new URL(req.url,'http://localhost').pathname;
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
    res.writeHead(200,{'content-type':'application/x-ndjson','x-eve-stream-version':'25'});
    for(const event of (holdStream?events.slice(0,1):events))res.write(JSON.stringify(event)+'\n');
    res.on("close",()=>closedStreams++);openStreams.push(res); return;
   }
   if(path.endsWith('/cancel'))return json(res,200,{ok:true,sessionId:'s1',status:'cancelling'});
   return json(res,200,{sessionId:'s1',deliveryId:'d1'});
  }
  const asset=path.startsWith('/assets/')?path.slice('/assets/'.length):'index.html';
  if(asset.includes('/')||asset.includes('..')){res.writeHead(404);return res.end();}
  try{
   let bytes=await readFile(dist+asset);
   if(asset==='index.html'&&authRequired)bytes=Buffer.from(bytes.toString().replace('</head>','<meta id="adam-browser-auth" content="required"></head>'));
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
 requests=[];authStatus=200;authSubject="alice";authDelay=0;authRequired=true;forbidden=false;holdStream=false;closedStreams=0;
 const context=await browser.newContext();
 // Catch accidental Google navigation or other network traffic in these tests.
 await context.route('**/*',route=>route.request().url().startsWith(origin+'/')?route.continue():route.abort());
 const page=await context.newPage(); const errors=[];page.on('pageerror',error=>errors.push(error.message));
 await page.goto(origin+path);await page.locator("textarea").waitFor();return {page,context,errors};
}
async function contains(page,text){await page.getByText(text,{exact:true}).waitFor();}

for (const status of [401,403]) test(`loading and signed-out HTTP ${status} states provide the Google login link`,async()=>{
 const {page:p,context,errors}=await page();authStatus=status;authDelay=400;
 await p.reload();await contains(p,'Checking your session…');
 await contains(p,'Sign in with Google');assert.equal(await p.locator('textarea').count(),0);
 assert.equal(await p.getByText('Sign in with Google').getAttribute('href'),'/auth/login');
 assert.deepEqual(errors,[]);await context.close();
});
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
 await new Promise(resolve=>setTimeout(resolve,100));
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
