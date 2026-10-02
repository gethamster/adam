import { readFileSync } from 'node:fs';
import { runInNewContext } from 'node:vm';
import assert from 'node:assert/strict';
import test from 'node:test';
import { randomUUID } from 'node:crypto';
const html = readFileSync(new URL('./work.html', import.meta.url), 'utf8');
const script = html.match(/<script>([\s\S]*?)<\/script>/)[1];
function harness() {
  const elements = new Map(), sent = [], timers = new Map();
  const element = () => ({ children: [], textContent: '', disabled: false, hidden: false, append(...children) { this.children.push(...children); }, replaceChildren(...children) { this.children = children; }, addEventListener(name, handler) { this[name] = handler; } });
  let receive;
  const parent = { postMessage(message) { sent.push(message); } };
  const context = { URL, console, Date, Map, TextEncoder, crypto: { randomUUID }, document: { createElement: element, getElementById(id) { if (!html.includes('id=\"' + id + '\"')) return null; if (!elements.has(id)) elements.set(id, element()); return elements.get(id); } }, window: { parent, addEventListener(_, callback) { receive = callback; } }, setTimeout(callback) { const id = timers.size + 1; timers.set(id, callback); return id; }, clearTimeout(id) { timers.delete(id); } };
  runInNewContext(script, context);
  return { elements, sent, context, receive: data => receive({ source: parent, data: { jsonrpc: '2.0', ...data } }), wrongSource: data => receive({ source: {}, data: { jsonrpc: '2.0', ...data } }), async initialize() { this.receive({ id: 1, result: { protocolVersion: '2026-01-26', hostCapabilities: { serverTools: {} } } }); await Promise.resolve(); } };
}

test('negotiates MCP Apps and ignores messages outside parent or before initialized', async () => {
  const app = harness();
  assert.equal(app.sent[0].method, 'ui/initialize');
  const state = { method: 'ui/notifications/tool-result', params: { structuredContent: { invocationId: 'inv1', status: 'completed' } } };
  app.receive(state); assert.notEqual(app.elements.get('status').textContent, 'Completed');
  app.wrongSource({ id: 1, result: {} }); assert.equal(app.sent.length, 1);
  await app.initialize(); assert.equal(app.sent[1].method, 'ui/notifications/initialized');
  app.receive(state); assert.equal(app.elements.get('status').textContent, 'Completed');
});

test('renders untrusted text without HTML and links only safe artifact references', async () => {
  const app = harness(); await app.initialize();
  app.receive({ method: 'ui/notifications/tool-result', params: { structuredContent: { invocationId: 'inv1', status: 'working', result: { message: '<img src=x onerror=alert(1)>', preview: { url: 'javascript:alert(1)' } } } } });
  assert.equal(app.elements.get('status').textContent, 'Working');
  assert.equal(runInNewContext("safeUrl('javascript:alert(1)')", app.context), null);
  assert.equal(runInNewContext("safeUrl('https://user:password@example.com')", app.context), null);
  assert.equal(runInNewContext("safeUrl('http://evil.test')", app.context), null);
  assert.equal(runInNewContext("safeUrl('http://localhost:3000/preview')", app.context), 'http://localhost:3000/preview');
  assert.equal(runInNewContext("display('https://example.com', 0, ['message']).children.length", app.context), 0);
  assert.equal(runInNewContext("display('https://example.com/p', 0, ['preview','url']).children[0].href", app.context), 'https://example.com/p');
  assert.equal(runInNewContext("display('<script>bad</script>').textContent", app.context), '<script>bad</script>');
  assert.ok(!script.includes('innerHTML'));
});

test('refresh reads current invocation without starting work and reports errors', async () => {
  const app = harness(); await app.initialize();
  app.receive({ method: 'ui/notifications/tool-result', params: { structuredContent: { invocationId: 'inv1', status: 'input_required', inputRequests: { q1: { prompt: 'Choose revision' } } } } });
  assert.equal(app.elements.get('requests').hidden, false);
  const refreshing = app.elements.get('refresh').click();
  assert.equal(app.sent[2].method, 'tools/call'); assert.equal(app.sent[2].params.name, 'agent_get');
  assert.equal(app.sent[2].params.arguments.invocationId, 'inv1');
  app.receive({ id: app.sent[2].id, error: { message: 'Access revoked' } }); await refreshing;
  assert.equal(app.elements.get('error').textContent, 'Access revoked');
});

test('empty, failed and cancelled states do not imply artifacts or releases', async () => {
  const app = harness(); await app.initialize();
  for (const status of ['completed','failed','cancelled']) {
    app.receive({ method: 'ui/notifications/tool-result', params: { structuredContent: { invocationId: 'inv1', status, ...(status === 'failed' ? { error: { message: 'Build failed' } } : {}) } } });
    assert.equal(app.elements.get('result').hidden, true);
  }
});

test('honors server polling interval and omits credential/signature payload fields', async () => {
  const app = harness(); await app.initialize();
  app.receive({ method: 'ui/notifications/tool-result', params: { structuredContent: { invocationId: 'inv1', status: 'working', pollAfterMs: 60000 } } });
  await app.elements.get('refresh').click();
  assert.equal(app.sent.length, 2);
  assert.match(app.elements.get('error').textContent, /Wait/);
  assert.equal(runInNewContext("display({payload_b64:'signed',signature_hex:'secret',access_token:'private'}).children[0].children.length", app.context), 0);
});

test('renders direct owner workflow results without creating a model invocation', async () => {
  const app = harness(); await app.initialize();
  app.receive({ method: 'ui/notifications/tool-result', params: { structuredContent: { httpStatus: 200, data: { threadId: 'shared-thread', version: 7 } } } });
  assert.equal(app.elements.get('status').textContent, 'Workspace');
  assert.equal(app.elements.get('refresh').disabled, true);
  assert.equal(app.elements.get('result').hidden, false);
  await app.elements.get('refresh').click();
  assert.equal(app.sent.length, 2);
});

const thread = () => ({ id: '11111111-1111-4111-8111-111111111111', version: 8, viewerId: '22222222-2222-4222-8222-222222222222', records: { artifacts: [{ id: '33333333-3333-4333-8333-333333333333', threadId: '11111111-1111-4111-8111-111111111111', title: 'Release plan', version: 3, permissions: { approve: true }, reviews: [{ reviewerId: '22222222-2222-4222-8222-222222222222', version: 3, status: 'pending' }] }] } });
const project = (app, data) => app.receive({ method: 'ui/notifications/tool-result', params: { structuredContent: { httpStatus: 200, data } } });

test('only offers a review assigned to the authoritative viewer at the current version', async () => {
  const app = harness(); await app.initialize();
  project(app, thread());
  assert.equal(app.elements.get('reviews').hidden, false);
  assert.equal(app.elements.get('refresh').disabled, false);
  for (const change of [
    value => { delete value.viewerId; },
    value => { value.viewerId = '44444444-4444-4444-8444-444444444444'; },
    value => { value.records.artifacts[0].reviews[0].version = 2; },
    value => { value.records.artifacts[0].permissions.approve = false; },
    value => { value.records.artifacts[0].threadId = '44444444-4444-4444-8444-444444444444'; },
  ]) {
    const value = thread(); change(value); project(app, value);
    assert.equal(app.elements.get('reviews').hidden, true);
  }
});

test('review is an explicit host tool call bound to thread and artifact versions', async () => {
  const app = harness(); await app.initialize(); project(app, thread());
  const submitting = runInNewContext("submitReview(reviewChoices(workspaceThread)[0], 'approved', '')", app.context);
  const call = app.sent.at(-1);
  assert.equal(call.method, 'tools/call'); assert.equal(call.params.name, 'system_workflow');
  const input = call.params.arguments;
  assert.equal(input.operation, 'threads.command');
  assert.equal(input.arguments.threadId, thread().id);
  assert.equal(input.arguments.expectedVersion, 8);
  assert.equal(input.arguments.action, 'review');
  assert.equal(input.arguments.payload.artifactId, thread().records.artifacts[0].id);
  assert.equal(input.arguments.payload.version, 3);
  assert.equal(input.arguments.payload.decision, 'approved');
  assert.ok(input.arguments.operationId);
  app.receive({ id: call.id, result: { isError: true, structuredContent: { httpStatus: 409, data: { error: 'Document changed. Refresh first.' } }, content: [{ type: 'text', text: 'Document changed. Refresh first.' }] } });
  await submitting;
  assert.equal(app.elements.get('reviews').hidden, true);
  assert.match(app.elements.get('error').textContent, /Document changed/);
});

test('requires change explanation and retries uncertain review with the same operation', async () => {
  const app = harness(); await app.initialize(); project(app, thread());
  await runInNewContext("submitReview(reviewChoices(workspaceThread)[0], 'changes_requested', '   ')", app.context);
  assert.equal(app.sent.length, 2);
  const first = runInNewContext("submitReview(reviewChoices(workspaceThread)[0], 'changes_requested', 'Fix the preview')", app.context);
  const call = app.sent.at(-1);
  app.receive({ id: call.id, error: { message: 'Connection interrupted' } }); await first;
  const retry = runInNewContext("submitReview(reviewChoices(workspaceThread)[0], 'changes_requested', 'Fix the preview')", app.context);
  const retried = app.sent.at(-1);
  assert.equal(retried.params.arguments.arguments.operationId, call.params.arguments.arguments.operationId);
  const result = thread(); result.version = 9; result.records.artifacts[0].reviews[0].status = 'changes_requested';
  app.receive({ id: retried.id, result: { structuredContent: { httpStatus: 200, data: result } } }); await retry;
  assert.equal(app.elements.get('reviews').hidden, true);
});
