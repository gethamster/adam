import { readFileSync } from 'node:fs';
import { runInNewContext } from 'node:vm';
import assert from 'node:assert/strict';
import test from 'node:test';
const html = readFileSync(new URL('./work.html', import.meta.url), 'utf8');
const script = html.match(/<script>([\s\S]*?)<\/script>/)[1];
function harness() {
  const elements = new Map(), sent = [], timers = new Map();
  const element = () => ({ children: [], textContent: '', disabled: false, hidden: false, append(...children) { this.children.push(...children); }, replaceChildren(...children) { this.children = children; }, addEventListener(name, handler) { this[name] = handler; } });
  let receive;
  const parent = { postMessage(message) { sent.push(message); } };
  const context = { URL, console, Date, Map, document: { createElement: element, getElementById(id) { if (!html.includes('id=\"' + id + '\"')) return null; if (!elements.has(id)) elements.set(id, element()); return elements.get(id); } }, window: { parent, addEventListener(_, callback) { receive = callback; } }, setTimeout(callback) { const id = timers.size + 1; timers.set(id, callback); return id; }, clearTimeout(id) { timers.delete(id); } };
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
