// Run beside @modelcontextprotocol/server@2.0.0; all credentials are synthetic.
// Stateful 2025-era routing mirrors Eve #4794's official SDK fixture.
import { createServer } from 'node:http';
import { readFileSync } from 'node:fs';
import { Readable } from 'node:stream';
import {
  fromJsonSchema, McpServer, WebStandardStreamableHTTPServerTransport,
} from '@modelcontextprotocol/server';
const { version } = JSON.parse(readFileSync(
  new URL('../package.json', import.meta.resolve('@modelcontextprotocol/server')), 'utf8',
));
if (version !== '2.0.0') throw new Error('requires @modelcontextprotocol/server@2.0.0');
const sessions = new Map();
const observations = [];
async function session(request) {
  const transport = new WebStandardStreamableHTTPServerTransport({
    sessionIdGenerator: () => crypto.randomUUID(),
    onsessioninitialized: id => sessions.set(id, transport),
    onsessionclosed: id => sessions.delete(id),
  });
  const server = new McpServer({ name: 'adam-stateful-reference', version });
  server.registerTool('echo', {
    inputSchema: fromJsonSchema({
      type: 'object', properties: { value: { type: 'number' } }, required: ['value'],
    }),
  }, async ({ value }) => ({
    content: [{ type: 'text', text: JSON.stringify({ value }) }],
    structuredContent: { value },
  }));
  await server.connect(transport);
  return transport.handleRequest(request);
}
async function route(request, message) {
  const id = request.headers.get('mcp-session-id');
  if (id === null) {
    if (request.method === 'POST' && message.method === 'initialize') {
      return session(request);
    }
    return Response.json({ error: 'No valid session ID provided' }, { status: 400 });
  }
  const transport = sessions.get(id);
  if (transport === undefined) {
    return Response.json({ error: 'Session not found' }, { status: 404 });
  }
  return transport.handleRequest(request);
}
const http = createServer(async (req, res) => {
  try {
    if (req.headers.authorization !== 'Bearer synthetic-reference-test') {
      res.writeHead(401, { 'www-authenticate': 'Bearer error="invalid_token"' }).end();
      return;
    }
    const chunks = [];
    let length = 0;
    for await (const chunk of req) {
      length += chunk.length;
      if (length > 65536) {
        res.writeHead(413).end();
        return;
      }
      chunks.push(chunk);
    }
    const body = Buffer.concat(chunks);
    const message = body.length ? JSON.parse(body) : {};
    const request = new Request(`http://127.0.0.1:${http.address().port}/mcp`, {
      method: req.method, headers: req.headers,
      ...(body.length ? { body, duplex: 'half' } : {}),
    });
    const response = await route(request, message);
    const entry = {
      method: req.method, rpc: message.method ?? null, status: response.status,
      sessionAttached: request.headers.has('mcp-session-id'), liveSessions: sessions.size,
    };
    observations.push(entry);
    console.log(JSON.stringify(entry));
    res.writeHead(response.status, Object.fromEntries(response.headers));
    if (response.body) {
      const stream = Readable.fromWeb(response.body);
      res.on('close', () => stream.destroy());
      stream.pipe(res);
    } else {
      res.end();
    }
  } catch {
    res.writeHead(500).end('synthetic reference fixture failed');
  }
});
http.listen(0, '127.0.0.1', () => {
  console.log(`REFERENCE_URL=http://127.0.0.1:${http.address().port}/mcp PACKAGE=${version}`);
});
process.on('SIGTERM', async () => {
  console.log(JSON.stringify({ observations, liveSessions: sessions.size }));
  for (const transport of sessions.values()) await transport.close();
  http.closeAllConnections();
  http.close();
});
