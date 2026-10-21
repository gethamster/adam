// Run from a scratch directory with @ai-sdk/mcp pinned to 2.0.80. All data is synthetic.
import { experimental_createMCPEventWebhook } from '@ai-sdk/mcp';
import { readFileSync } from 'node:fs';
const { version } = JSON.parse(readFileSync(
  new URL(import.meta.resolve('@ai-sdk/mcp/package.json')),
  'utf8',
));
if (version !== '2.0.80') throw new Error('This fixture requires @ai-sdk/mcp@2.0.80');
const secret = 'whsec_AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=';
const body = '{"type":"verification","challenge":"native-round-trip"}';
const signature = 'v1,xmXNAtcus8OJx6h/GB9yK/IjHr+/RJfOMiXeIoWce1o=';
const saved = Date.now;
Date.now = () => 1792540800000;
try {
  const handler = experimental_createMCPEventWebhook({
    store: {
      get: async key => key === 'fixture' ? { delivery: { secret } } : undefined,
    },
    onEvent: async () => {
      throw new Error('verification must not dispatch an event');
    },
  });
  const request = sign => new Request(
    'https://callback.example/events?mcp_event_subscription=fixture',
    {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        'x-mcp-subscription-id': 'synthetic-id',
        'webhook-id': 'message-1',
        'webhook-timestamp': '1792540800',
        'webhook-signature': sign,
      },
      body,
    },
  );
  const valid = await handler(request(signature));
  const payload = await valid.json();
  const rotated = await handler(request('v1,%%% ' + signature));
  const urlsafe = await handler(request(signature.replaceAll('+', '-').replaceAll('/', '_')));
  const invalid = await handler(request('v1,AA=='));
  if (valid.status !== 200 || payload.challenge !== 'native-round-trip' ||
      rotated.status !== 200 || urlsafe.status !== 200 || invalid.status !== 401) {
    throw new Error('reference event verification failed');
  }
  console.log(JSON.stringify({
    package: `@ai-sdk/mcp@${version}`,
    valid: valid.status,
    rotation: rotated.status,
    base64url: urlsafe.status,
    invalid: invalid.status,
    agentDispatched: false,
  }));
} finally {
  Date.now = saved;
}
