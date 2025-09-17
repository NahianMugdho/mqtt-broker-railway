'use strict';

const cluster = require('cluster');
const os = require('os');
const fs = require('fs');
const path = require('path');
const net = require('net');
const tls = require('tls');
const express = require('express');
const promClient = require('prom-client');
const pino = require('pino')({ level: process.env.LOG_LEVEL || 'info' });

const { createClient } = require('redis');
const MQEMITTER_REDIS = require('mqemitter-redis');
const aedesPersistenceRedis = require('aedes-persistence-redis');
const Aedes = require('aedes');

require('dotenv').config();

// ---------------- Config ----------------
const REDIS_URL = process.env.REDIS_URL || 'redis://127.0.0.1:6379';
const TLS_PORT = parseInt(process.env.MQTT_TLS_PORT || '8883', 10);
const TCP_PORT = parseInt(process.env.MQTT_PORT || '1883', 10);
const HTTP_PORT = parseInt(process.env.HTTP_PORT || '3001', 10);
const WORKERS = parseInt(process.env.WORKERS || Math.min(os.cpus().length, 4), 10);
const MAX_INFLIGHT = parseInt(process.env.MAX_INFLIGHT || '100', 10);
const CLIENT_PUB_RATE = parseInt(process.env.CLIENT_PUB_RATE || '200', 10);
const CLIENT_SUBS_LIMIT = parseInt(process.env.CLIENT_SUBS_LIMIT || '1000', 10);
const TOKEN_BUCKET_INTERVAL = 500;

// ---------------- TLS Files from Env ----------------
const TLS_CERT_PATH = path.resolve(__dirname, 'broker.crt');
const TLS_KEY_PATH = path.resolve(__dirname, 'broker.key');

if (process.env.TLS_CERT_CONTENT && process.env.TLS_KEY_CONTENT) {
  fs.writeFileSync(TLS_CERT_PATH, process.env.TLS_CERT_CONTENT);
  fs.writeFileSync(TLS_KEY_PATH, process.env.TLS_KEY_CONTENT);
} else {
  console.error('TLS_CERT_CONTENT or TLS_KEY_CONTENT missing');
}

// ---------------- Redis ----------------
async function waitForRedis(url) {
  const client = createClient({ url });
  client.on('error', err => pino.warn(`Redis connection error: ${err.message}`));
  try {
    await client.connect();
    await client.ping();
    await client.quit();
    pino.info('Redis connection successful');
    return true;
  } catch (err) {
    pino.warn(`Redis connection failed: ${err.message}`);
    return false;
  }
}

// ---------------- Master ----------------
if (cluster.isMaster) {
  pino.info(`[master] starting ${WORKERS} worker(s)`);
  for (let i = 0; i < WORKERS; i++) cluster.fork();
  cluster.on('exit', worker => {
    pino.warn(`[master] worker ${worker.process.pid} died. Restarting...`);
    cluster.fork();
  });
} else {
  (async () => {
    // Wait for Redis
    let redisReady = false;
    let attempts = 0;
    while (!redisReady && attempts < 10) {
      attempts++;
      redisReady = await waitForRedis(REDIS_URL);
      if (!redisReady) await new Promise(r => setTimeout(r, 2000));
    }
    if (!redisReady) throw new Error('Failed to connect to Redis');

    // ---------------- Aedes ----------------
    const mq = MQEMITTER_REDIS({ url: REDIS_URL });
    const persistence = aedesPersistenceRedis({ url: REDIS_URL });
    const aedes = Aedes({
      persistence,
      mq,
      concurrency: 1000,
      heartbeatInterval: 60000
    });

    // ---------------- Rate Limiting ----------------
    const tokenBuckets = new Map();
    function getBucket(clientId) {
      if (!tokenBuckets.has(clientId)) {
        tokenBuckets.set(clientId, { tokens: CLIENT_PUB_RATE, last: Date.now() });
      }
      return tokenBuckets.get(clientId);
    }
    setInterval(() => {
      const now = Date.now();
      for (const [id, b] of tokenBuckets) {
        const elapsed = (now - b.last) / 1000;
        b.tokens = Math.min(CLIENT_PUB_RATE, b.tokens + elapsed * CLIENT_PUB_RATE);
        b.last = now;
      }
    }, TOKEN_BUCKET_INTERVAL);

    // ---------------- Auth ----------------
    aedes.authenticate = (client, username, password, callback) => {
      const pw = password ? password.toString() : '';
      if (process.env.MQTT_USER && process.env.MQTT_PASS) {
        if (username === process.env.MQTT_USER && pw === process.env.MQTT_PASS) return callback(null, true);
      }
      const err = new Error('Auth failed');
      err.returnCode = 4;
      return callback(err, false);
    };

    aedes.authorizePublish = (client, packet, cb) => {
      try {
        const bucket = getBucket(client.id);
        if (bucket.tokens < 1) return cb(new Error('Rate limit exceeded'));
        bucket.tokens -= 1;
        if (client.inflight >= MAX_INFLIGHT) return cb(new Error('Too many inflight messages'));
        if (packet.payload && packet.payload.length > parseInt(process.env.MAX_PAYLOAD || '1048576')) return cb(new Error('Payload too large'));
        return cb(null);
      } catch (e) { return cb(e); }
    };

    aedes.authorizeSubscribe = (client, sub, callback) => {
      if (client.subscriptions && Object.keys(client.subscriptions).length >= CLIENT_SUBS_LIMIT) return callback(new Error('Subscription limit reached'));
      return callback(null, sub);
    };

    // ---------------- Logging ----------------
    aedes.on('client', c => pino.info(`[broker] client connected: ${c.id}`));
    aedes.on('clientDisconnect', c => pino.info(`[broker] client disconnected: ${c.id}`));
    aedes.on('publish', (pkt, c) => c ? pino.debug(`[broker] publish from ${c.id} topic=${pkt.topic}`) : null);
    aedes.on('error', err => pino.error(`[broker] error ${err.message}`));

    // ---------------- TLS Server ----------------
    const tlsOptions = {
      key: fs.readFileSync(TLS_KEY_PATH),
      cert: fs.readFileSync(TLS_CERT_PATH),
      maxVersion: 'TLSv1.2',
      requestCert: false,
      rejectUnauthorized: false,
      allowHalfOpen: true
    };
    const tlsServer = tls.createServer({ ...tlsOptions, reusePort: true }, aedes.handle);
    tlsServer.listen(TLS_PORT, () => pino.info(`[broker] TLS MQTT listening on ${TLS_PORT}`));
    tlsServer.on('error', e => pino.error('[broker] TLS server error', e));

    // ---------------- TCP Server ----------------
    if (process.env.ENABLE_TCP === 'true') {
      const tcpServer = net.createServer({ allowHalfOpen: true, reusePort: true }, aedes.handle);
      tcpServer.listen(TCP_PORT, () => pino.info(`[broker] TCP MQTT listening on ${TCP_PORT}`));
    }

    // ---------------- HTTP Metrics ----------------
    const app = express();
    promClient.collectDefaultMetrics({ prefix: 'aedes_' });
    const connectedClients = new promClient.Gauge({ name: 'aedes_connected_clients', help: 'connected clients' });
    const totalPub = new promClient.Counter({ name: 'aedes_total_publishes', help: 'total publishes' });

    setInterval(() => connectedClients.set(aedes.connectedClients || 0), 1000);
    aedes.on('publish', (pkt, c) => totalPub.inc());

    app.get('/status', (req, res) => res.json({ broker: 'running', clients: aedes.connectedClients, pid: process.pid, uptime: process.uptime() }));
    app.get('/metrics', async (req, res) => {
      res.set('Content-Type', promClient.register.contentType);
      res.end(await promClient.register.metrics());
    });

    app.listen(HTTP_PORT, () => pino.info(`[http] status/metrics listening on ${HTTP_PORT}`));

  })().catch(err => {
    pino.error('[worker] fatal error', { error: err.message, stack: err.stack });
    process.exit(1);
  });
