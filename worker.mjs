import { httpServerHandler } from 'cloudflare:node';
import { MongoClient } from 'mongodb';
import api from './index.cjs';

const { handleChannelSync, dbStore } = api;
const expressHandler = httpServerHandler({ port: 3000 });

// Gives the Workers socket the small slice of the `ws` API that handleChannelSync uses
function adaptSocket(server) {
  const listeners = { close: [], error: [] };
  server.addEventListener('close', () => listeners.close.forEach(f => f()));
  server.addEventListener('error', () => listeners.error.forEach(f => f()));
  return {
    get readyState() { return server.readyState; },
    send: (data) => server.send(data),
    close: () => { try { server.close(1000, 'done'); } catch {} },
    on: (evt, fn) => { (listeners[evt] ??= []).push(fn); },
  };
}

function pinWatch() {
  const [client, server] = Object.values(new WebSocketPair());
  server.accept();
  console.log('WS connected (pin-watch)');
  server.addEventListener('close', () => console.log('WS disconnected (pin-watch)'));
  return new Response(null, { status: 101, webSocket: client });
}

function channels(request, env, ctx) {
  const [client, server] = Object.values(new WebSocketPair());
  server.accept();
  console.log('WS connected (channels)');
  const ws = adaptSocket(server);
  const u = new URL(request.url);

  ctx.waitUntil((async () => {
    const mongo = new MongoClient(env.MONGO_URI);
    try {
      await mongo.connect();
      await dbStore.run({ db: mongo.db('IPTV') }, () =>
        handleChannelSync(ws, { url: u.pathname + u.search }));
    } catch (err) {
      console.error('❌ channel sync fatal error:', err);
      try { ws.send(JSON.stringify({ type: 'error', message: 'Internal server error' })); } catch {}
      ws.close();
    } finally {
      await mongo.close().catch(() => {});
    }
  })());

  return new Response(null, { status: 101, webSocket: client });
}

export default {
  async fetch(request, env, ctx) {
    const { pathname } = new URL(request.url);
    if (request.headers.get('Upgrade') === 'websocket') {
      if (pathname === '/ws/pin-watch') return pinWatch();
      if (pathname === '/ws/channels') return channels(request, env, ctx);
      return new Response('Not found', { status: 404 });
    }
    return expressHandler.fetch(request, env, ctx);
  },
};