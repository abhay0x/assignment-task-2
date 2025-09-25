require('dotenv').config();
const express = require('express');
const http = require('http');
const axios = require('axios');
const NodeCache = require('node-cache');
const { Server } = require('socket.io');

const app = express();
app.use(express.json());
app.use(express.static('public')); 

const server = http.createServer(app);
const io = new Server(server); 


const PORT = process.env.PORT || 3000;
const POLL_INTERVAL_MS = parseInt(process.env.POLL_INTERVAL_MS || '30000', 10);
const CACHE_TTL_SEC = parseInt(process.env.CACHE_TTL_SEC || '30', 10);
const COINGECKO_KEY = process.env.COINGECKO_API_KEY || '';

const API_BASE = COINGECKO_KEY ? 'https://pro-api.coingecko.com/api/v3' : 'https://api.coingecko.com/api/v3';
const API_HEADERS = COINGECKO_KEY ? { 'x-cg-pro-api-key': COINGECKO_KEY } : {};


const cache = new NodeCache({ stdTTL: CACHE_TTL_SEC, checkperiod: CACHE_TTL_SEC * 0.5 });


const subscriptionsBySocket = new Map();

const coinSubscribers = new Map();

const alertsBySocket = new Map();

function addSubscription(socketId, coin, vs = 'usd') {
  if (!subscriptionsBySocket.has(socketId)) subscriptionsBySocket.set(socketId, new Map());
  subscriptionsBySocket.get(socketId).set(coin, vs);

  if (!coinSubscribers.has(coin)) coinSubscribers.set(coin, new Set());
  coinSubscribers.get(coin).add(socketId);
}

function removeSubscription(socketId, coin) {
  if (subscriptionsBySocket.has(socketId)) {
    subscriptionsBySocket.get(socketId).delete(coin);
    if (subscriptionsBySocket.get(socketId).size === 0) subscriptionsBySocket.delete(socketId);
  }
  if (coinSubscribers.has(coin)) {
    coinSubscribers.get(coin).delete(socketId);
    if (coinSubscribers.get(coin).size === 0) coinSubscribers.delete(coin);
  }
}

function getTrackedCoins() {
  return Array.from(coinSubscribers.keys());
}

function getTrackedVsCurrencies() {
  const set = new Set();
  subscriptionsBySocket.forEach(map => {
    for (const vs of map.values()) set.add(vs);
  });
  return Array.from(set);
}


async function fetchPricesBulk(ids, vsList) {
  if (ids.length === 0 || vsList.length === 0) return;
  const idsParam = encodeURIComponent(ids.join(','));
  const vsParam = encodeURIComponent(vsList.join(','));
  const url = `${API_BASE}/simple/price?ids=${idsParam}&vs_currencies=${vsParam}&include_24hr_change=true`;
  try {
    const res = await axios.get(url, { headers: API_HEADERS, timeout: 15000 });
    const data = res.data || {};
   
    for (const coin of Object.keys(data)) {
      for (const vs of vsList) {
        const price = data[coin] && data[coin][vs];
        const change = data[coin] && data[coin][`${vs}_24h_change`];
        if (price !== undefined) {
          cache.set(`${coin}:${vs}`, { coin, vs, price, change, ts: Date.now() });
        }
      }
    }
  } catch (err) {
    console.warn('Error fetching CoinGecko:', err.message || err.toString());
  }
}


async function poller() {
  const coins = getTrackedCoins();
  if (coins.length === 0) return;
  const vsList = getTrackedVsCurrencies();

  await fetchPricesBulk(coins, vsList.length ? vsList : ['usd']);


  for (const coin of coins) {
    const subscribers = coinSubscribers.get(coin);
    if (!subscribers) continue;
    for (const socketId of subscribers) {
      const subMap = subscriptionsBySocket.get(socketId);
      if (!subMap) continue;
      const vs = subMap.get(coin) || 'usd';
      const cached = cache.get(`${coin}:${vs}`);
      if (cached) {
        const socket = io.sockets.sockets.get(socketId);
        if (socket) {
          socket.emit('priceUpdate', { coin, vs, price: cached.price, change: cached.change, ts: cached.ts });
        }
      }
    }
  }

  for (const [socketId, alerts] of alertsBySocket.entries()) {
    const socket = io.sockets.sockets.get(socketId);
    if (!socket) continue;
    const toRemove = [];
    for (let i = 0; i < alerts.length; i++) {
      const al = alerts[i];
      const cached = cache.get(`${al.coin}:${al.vs}`);
      if (!cached) continue;
      const price = cached.price;
      let triggered = false;
      if (al.condition === 'above' && price >= al.value) triggered = true;
      if (al.condition === 'below' && price <= al.value) triggered = true;
      if (triggered) {
        socket.emit('alert', { id: al.id, coin: al.coin, vs: al.vs, price, condition: al.condition, value: al.value, ts: Date.now() });
        toRemove.push(i);
      }
    }
   
    if (toRemove.length) {
      alertsBySocket.set(socketId, alerts.filter((_, idx) => !toRemove.includes(idx)));
    }
  }
}  
 

setInterval(poller, POLL_INTERVAL_MS);


io.on('connection', (socket) => {
  console.log('client connected', socket.id);


  socket.on('subscribe', (payload = {}) => {
    const coins = Array.isArray(payload.coins) ? payload.coins : (payload.coins ? [payload.coins] : []);
    const vs = payload.vs || 'usd';
    for (const coin of coins) {
      addSubscription(socket.id, coin, vs);
    }
    
    const updates = [];
    for (const coin of coins) {
      const cached = cache.get(`${coin}:${vs}`);
      if (cached) updates.push({ coin, vs, price: cached.price, change: cached.change, ts: cached.ts });
    }
    if (updates.length) socket.emit('bulkPrices', updates);
  });

  socket.on('unsubscribe', (payload = {}) => {
    const coins = Array.isArray(payload.coins) ? payload.coins : (payload.coins ? [payload.coins] : []);
    for (const coin of coins) removeSubscription(socket.id, coin);
  });

  socket.on('setAlert', (payload) => {
    if (!payload || !payload.coin || !payload.vs || !payload.condition || typeof payload.value !== 'number') {
      socket.emit('errorMsg', 'Invalid alert payload');
      return;
    }
    const al = { id: `al_${Date.now()}_${Math.random().toString(36).slice(2,8)}`, coin: payload.coin, vs: payload.vs, condition: payload.condition, value: payload.value };
    if (!alertsBySocket.has(socket.id)) alertsBySocket.set(socket.id, []);
    alertsBySocket.get(socket.id).push(al);

    const cached = cache.get(`${al.coin}:${al.vs}`);
    if (cached) {
      const price = cached.price;
      let triggered = false;
      if (al.condition === 'above' && price >= al.value) triggered = true;
      if (al.condition === 'below' && price <= al.value) triggered = true;
      if (triggered) {
        socket.emit('alert', { id: al.id, coin: al.coin, vs: al.vs, price, condition: al.condition, value: al.value, ts: Date.now() });
        
        alertsBySocket.set(socket.id, alertsBySocket.get(socket.id).filter(a => a.id !== al.id));
        return;
      }
    }
    socket.emit('alertSet', al);
  });


  socket.on('clearAlerts', () => {
    alertsBySocket.delete(socket.id);
    socket.emit('alertsCleared');
  });

  socket.on('disconnect', () => {
    console.log('client disconnected', socket.id);
 
    const subMap = subscriptionsBySocket.get(socket.id);
    if (subMap) {
      for (const coin of subMap.keys()) {
        removeSubscription(socket.id, coin);
      }
    }
    subscriptionsBySocket.delete(socket.id);
    alertsBySocket.delete(socket.id);
  });
});


app.get('/api/price', (req, res) => {
  const coin = req.query.coin;
  const vs = (req.query.vs || 'usd').toLowerCase();
  if (!coin) return res.status(400).send({ error: 'coin query param required (CoinGecko id like bitcoin)' });
  const cached = cache.get(`${coin}:${vs}`);
  if (cached) return res.json(cached);
 
  fetchPricesBulk([coin], [vs]).then(() => {
    const c = cache.get(`${coin}:${vs}`);
    if (c) return res.json(c);
    return res.status(502).json({ error: 'price not available' });
  }).catch(e => res.status(500).json({ error: e.message || 'fetch error' }));
});

server.listen(PORT, () => console.log(`Server running on http://localhost:${PORT}`));
