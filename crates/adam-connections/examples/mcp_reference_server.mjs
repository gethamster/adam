// Copy beside an npm install of @modelcontextprotocol/server@2.0.0; scripts disabled.
// Loopback-only synthetic identity fixture, never a production authorization boundary.
import {createServer} from 'node:http';
import {Readable} from 'node:stream';
import {createMcpHandler, fromJsonSchema, McpServer} from '@modelcontextprotocol/server';
const mode=process.env.ADAM_MCP_TEST_RESPONSE_MODE ?? 'json';
const handler=createMcpHandler(()=>{
 const server=new McpServer({name:'adam-reference-sdk',version:'2.0.0'},{supportedProtocolVersions:['2026-07-28']});
 server.registerTool('echo',{inputSchema:fromJsonSchema({type:'object',properties:{value:{type:'number'}},required:['value'],additionalProperties:false})},async({value})=>({content:[{type:'text',text:JSON.stringify({value})}],structuredContent:{value}}));
 return server;
},{legacy:'reject',responseMode:mode,keepAliveMs:0});
const http=createServer(async(req,res)=>{
 try {
  if(req.headers.authorization!=='Bearer synthetic-reference-test'){
   res.writeHead(401,{'www-authenticate':'Bearer error="invalid_token"'}).end();
   console.log(JSON.stringify({status:401})); return;
  }
  const chunks=[];for await(const chunk of req)chunks.push(chunk);
  const body=Buffer.concat(chunks);
  const message=body.length?JSON.parse(body):{};
  console.log(JSON.stringify({method:message.method,protocol:req.headers['mcp-protocol-version'],mcpMethod:req.headers['mcp-method'],mcpName:req.headers['mcp-name']}));
  const request=new Request(`http://${req.headers.host}${req.url}`,{method:req.method,headers:req.headers,...(body.length?{body,duplex:'half'}:{})});
  const response=await handler.fetch(request);
  res.writeHead(response.status,Object.fromEntries(response.headers));
  if(response.body)Readable.fromWeb(response.body).pipe(res);else res.end();
 } catch(error){res.writeHead(500).end(String(error));}
});
http.listen(0,'127.0.0.1',()=>console.log(`REFERENCE_URL=http://127.0.0.1:${http.address().port}/mcp MODE=${mode}`));
process.on('SIGTERM',async()=>{await handler.close();http.close();});
