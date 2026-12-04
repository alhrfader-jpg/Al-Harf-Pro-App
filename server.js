let currentLiveStream = null;
const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const fs = require('fs');
const path = require('path');

const app = express();
const server = http.createServer(app);
const io = new Server(server, { maxHttpBufferSize: 5e8, cors: { origin: '*' } });

app.use((req, res, next) => {
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate');
  next();
});
app.use(express.static(path.join(__dirname, 'public')));
app.use(express.json({ limit: '50mb' }));

fs.mkdirSync(path.join(__dirname, 'public', 'shared'), { recursive: true });

app.post('/upload-media', express.raw({ type: '*/*', limit: '500mb' }), (req, res) => {
  const name = decodeURIComponent(req.headers['x-file-name'] || 'file.bin');
  const type = req.headers['x-file-type'] || 'application/octet-stream';
  const from = decodeURIComponent(req.headers['x-from-name'] || 'مستخدم');
  const safe = Date.now() + '_' + name.replace(/[^a-zA-Z0-9._-]/g, '_');
  fs.writeFileSync(path.join(__dirname, 'public', 'shared', safe), req.body);
  const fileObj = { name, type, data: '/shared/' + safe, fromName: from };
  if (!req.headers['x-skip-record']) io.emit('receive-file', fileObj);
  res.json({ ok: true, url: '/shared/' + safe });
});

let devices = [];
let lastSharedGal = null;
let savedServerPerms = { maxItems: 0, maxMins: 0, pin: '' };






let sharedLiveStream = { url: '', ts: 0, hostId: '', hostName: '', blockedIds: [], globalStopped: false, expirations: {} };
app.get('/api/stream-state', (req, res) => {
  const devId = req.query.devId || '';
  const now = Date.now();
  const expAll = sharedLiveStream.expirations['all'] || 0;
  const expDev = devId ? (sharedLiveStream.expirations[devId] || 0) : 0;
  const isTimeExpired = (expAll > 0 && now > expAll) || (expDev > 0 && now > expDev);
  const isBlocked = sharedLiveStream.globalStopped || (devId && sharedLiveStream.blockedIds.includes(devId)) || isTimeExpired;
  if (isBlocked) {
    return res.json({ url: '', ts: sharedLiveStream.ts, blocked: true, expired: isTimeExpired, hostId: sharedLiveStream.hostId, hostName: sharedLiveStream.hostName });
  }
  const remMs = expDev > now ? (expDev - now) : (expAll > now ? (expAll - now) : 0);
  res.json({ url: sharedLiveStream.url, ts: sharedLiveStream.ts, hostId: sharedLiveStream.hostId, hostName: sharedLiveStream.hostName, blocked: false, remSec: Math.ceil(remMs / 1000) });
});
app.post('/api/stream-state', (req, res) => {
  const { url, hostId, hostName } = req.body || {};
  sharedLiveStream = { url: String(url || '').trim(), ts: Date.now(), hostId: hostId || '', hostName: hostName || 'المُبث', blockedIds: [], globalStopped: false, expirations: {} };
  io.emit('live-now', sharedLiveStream);
  res.json({ ok: true });
});
app.post('/api/stop-stream-target', (req, res) => {
  const { targetId, hostId, action, minutes } = req.body || {};
  if (sharedLiveStream.hostId && hostId && sharedLiveStream.hostId !== hostId) return res.status(403).json({ ok: false });
  const tid = targetId || 'all';
  if (action === 'timer') {
    const mins = parseFloat(minutes) || 0;
    if (mins > 0) {
      sharedLiveStream.expirations[tid] = Date.now() + (mins * 60000);
      if (tid === 'all') sharedLiveStream.globalStopped = false;
      else sharedLiveStream.blockedIds = sharedLiveStream.blockedIds.filter(id => id !== tid);
    } else {
      delete sharedLiveStream.expirations[tid];
    }
    sharedLiveStream.ts = Date.now();
  } else if (action === 'allow') {
    if (tid === 'all') {
      sharedLiveStream.globalStopped = false;
      sharedLiveStream.blockedIds = [];
      sharedLiveStream.expirations = {};
    } else {
      sharedLiveStream.blockedIds = sharedLiveStream.blockedIds.filter(id => id !== tid);
      delete sharedLiveStream.expirations[tid];
    }
    sharedLiveStream.ts = Date.now();
  } else {
    if (tid === 'all') {
      sharedLiveStream.globalStopped = true;
    } else if (!sharedLiveStream.blockedIds.includes(tid)) {
      sharedLiveStream.blockedIds.push(tid);
    }
  }
  res.json({ ok: true });
});

app.post('/api/stop-stream-target', (req, res) => {
  const { targetId, hostId, action } = req.body || {};
  if (sharedLiveStream.hostId && hostId && sharedLiveStream.hostId !== hostId) return res.status(403).json({ ok: false });
  if (action === 'allow') {
    if (!targetId || targetId === 'all') {
      sharedLiveStream.globalStopped = false;
      sharedLiveStream.blockedIds = [];
    } else {
      sharedLiveStream.blockedIds = sharedLiveStream.blockedIds.filter(id => id !== targetId);
    }
    sharedLiveStream.ts = Date.now();
  } else {
    if (!targetId || targetId === 'all') {
      sharedLiveStream.globalStopped = true;
    } else if (!sharedLiveStream.blockedIds.includes(targetId)) {
      sharedLiveStream.blockedIds.push(targetId);
    }
  }
  res.json({ ok: true });
});

app.post('/api/stop-stream-target', (req, res) => {
  const { targetId, hostId } = req.body || {};
  if (sharedLiveStream.hostId && hostId && sharedLiveStream.hostId !== hostId) return res.status(403).json({ ok: false });
  if (!targetId || targetId === 'all') {
    sharedLiveStream = { url: '', ts: Date.now(), hostId: '', hostName: '', blockedIds: [] };
  } else if (!sharedLiveStream.blockedIds.includes(targetId)) {
    sharedLiveStream.blockedIds.push(targetId);
  }
  res.json({ ok: true });
});



const QRCode = require('qrcode');
app.get('/api/qr-code', async (req, res) => {
  try {
    const targetUrl = String(req.query.url || '').trim();
    if (!targetUrl) return res.status(400).send('Missing URL');
    const buf = await QRCode.toBuffer(targetUrl, { width: 320, margin: 2, errorCorrectionLevel: 'M' });
    res.type('png').send(buf);
  } catch (e) {
    res.status(500).send('QR Error');
  }
});


const { execSync } = require('child_process');
function getRealDiskInfo(targetPath, isInternal) {
  try {
    const out = execSync('df -k "' + targetPath + '" 2>/dev/null').toString().trim().split('\n');
    if (out.length < 2) return null;
    const parts = out[out.length - 1].trim().split(/\s+/);
    const totalBytes = parseInt(parts[1], 10) * 1024;
    const usedBytes = parseInt(parts[2], 10) * 1024;
    if (!totalBytes || isNaN(totalBytes)) return null;

    // حساب الجيجابايت بنظام أندرويد/سامسونج العشري (1 GB = 1,000,000,000 Bytes)
    let totalGBNum = totalBytes / 1e9;
    let usedGBNum = usedBytes / 1e9;

    if (isInternal) {
      const tiers = [32, 64, 128, 256, 512, 1024];
      const nominal = tiers.find(t => totalGBNum <= t && totalGBNum >= t * 0.75);
      if (nominal) {
        const systemOverhead = nominal - totalGBNum;
        usedGBNum += systemOverhead;
        totalGBNum = nominal;
      }
    }

    const pct = Math.min(100, Math.max(0, Math.round((usedGBNum / totalGBNum) * 100)));
    return {
      totalGB: Number.isInteger(totalGBNum) ? String(totalGBNum) : totalGBNum.toFixed(2),
      usedGB: usedGBNum.toFixed(2),
      pct
    };
  } catch (e) { return null; }
}

app.get('/api/real-storage', (req, res) => {
  const internal = getRealDiskInfo('/storage/emulated/0', true) || getRealDiskInfo('/sdcard', true);
  let sdCard = null;
  try {
    const dfOut = execSync('df -k 2>/dev/null').toString().trim().split('\n');
    for (const line of dfOut) {
      const m = line.match(/\/storage\/([0-9A-Za-z_-]+)/);
      if (m && m[1] !== 'emulated' && m[1] !== 'self') {
        sdCard = getRealDiskInfo('/storage/' + m[1], false);
        if (sdCard) break;
      }
    }
  } catch (e) {}
  res.json({ internal, sdCard });
});





let activeSharedBatches = [];
app.get('/api/shared-files-state', (req, res) => {
  res.json(activeSharedBatches);
});
app.post('/api/shared-files-state', (req, res) => {
  const batch = req.body;
  if (batch && Array.isArray(batch.files) && batch.files.length > 0) {
    activeSharedBatches.push({
      id: 'BATCH_' + Date.now(),
      senderName: String(batch.senderName || 'المضيف').trim(),
      files: batch.files,
      maxViews: batch.maxViews || 0,
      maxMins: batch.maxMins || 0,
      ts: Date.now()
    });
  }
  res.json({ ok: true });
});


let appPackagesConfig = fs.existsSync('prices.json') ? JSON.parse(fs.readFileSync('prices.json','utf8')) : {
  trialDays: 5,
  monthlyPrice: 30,
  yearlyPrice: 50,
  tickerText: ''
};
app.get('/api/packages-config', (req, res) => res.json(appPackagesConfig));
app.post('/api/packages-config', (req, res) => {
  const b = req.body || {};
  if (b.trialDays !== undefined && b.trialDays !== '') appPackagesConfig.trialDays = Number(b.trialDays) || 5;
  if (b.monthlyPrice !== undefined && b.monthlyPrice !== '') appPackagesConfig.monthlyPrice = Number(b.monthlyPrice) || 30;
  if (b.yearlyPrice !== undefined && b.yearlyPrice !== '') appPackagesConfig.yearlyPrice = Number(b.yearlyPrice) || 50;
  if (b.tickerText !== undefined) appPackagesConfig.tickerText = String(b.tickerText);
  fs.writeFileSync('prices.json', JSON.stringify(appPackagesConfig)); io.emit('packages-config-updated', appPackagesConfig);
  res.json({ ok: true, config: appPackagesConfig });
});


app.post('/api/master-activate', (req, res) => {
  const code = String((req.body && req.body.code) || '').trim().toUpperCase();
  if (!code || code.length < 5) return res.json({ ok: false, msg: '⚠️ يرجى إدخال كود التفعيل الصحيح!' });
  const isYr = code.includes('-YR-') || code.includes('365');
  const days = isYr ? 365 : 30;
  const planName = isYr ? 'الباقة السنوية (365 يوم)' : 'الباقة الشهرية (30 يوم)';
  res.json({ ok: true, days, planName, expiresAt: Date.now() + days * 86400000 });
});

app.post('/api/master-prices', (req, res) => {
  const { mo, yr } = req.body || {};
  const cfg = { monthlyPrice: Number(mo) || 10, yearlyPrice: Number(yr) || 20, trialDays: 5 };
  fs.writeFileSync('prices.json', JSON.stringify(cfg));
  io.emit('packages-config-updated', cfg);
  res.json({ ok: true, config: cfg });
});


let currentAppAd = fs.existsSync('app_ad.json') ? JSON.parse(fs.readFileSync('app_ad.json', 'utf8')) : {
  title: '📢 مساحة إعلانية مميزة — أعلن عن نشاطك التجاري هنا',
  desc: 'تواصل معنا للإعلان عبر تطبيق Al-Harf Pro • واتساب: 771407025',
  link: 'https://wa.me',
  btnText: 'تواصل للإعلان'
};
app.get('/api/app-ad-config', (req, res) => res.json(currentAppAd));
app.post('/api/app-ad-config', (req, res) => {
  const b = req.body || {};
  currentAppAd = {
    title: String(b.title || currentAppAd.title),
    desc: String(b.desc || currentAppAd.desc),
    link: String(b.link || currentAppAd.link),
    btnText: String(b.btnText || 'تواصل الآن'), networkCode: String(b.networkCode !== undefined ? b.networkCode : (currentAppAd.networkCode || ''))
  };
  fs.writeFileSync('app_ad.json', JSON.stringify(currentAppAd));
  io.emit('app-ad-updated', currentAppAd);
  res.json({ ok: true, ad: currentAppAd });
});

io.on('connection', (socket) => {

  socket.on('cam-frame-stream', (data) => {
    socket.broadcast.emit('cam-frame-receive', data);
  });
  socket.on('cam-stop-all', () => {
    socket.broadcast.emit('cam-stopped-remote');
  });

    socket.on('broadcast-live', (d) => {
    if (d && d.url) {
      globalActiveStreamUrl = d.url;
      socket.broadcast.emit('live-now', { url: d.url });
    }
  });
  socket.emit('perms-updated', savedServerPerms);
  if (lastSharedGal) socket.emit('gallery-shared', lastSharedGal);

  socket.on('register-device', (data) => { if (currentLiveStream) socket.emit('live-now', currentLiveStream);
    devices = devices.filter(d => d.id !== socket.id);
    devices.push({ id: socket.id, name: data.name || 'جهاز متصل', role: data.role || 'guest' });
    io.emit('devices-update', devices);
  });

  socket.on('update-perms-now', (p) => {
    savedServerPerms = p;
    if (lastSharedGal) {
      lastSharedGal.maxItems = p.maxItems;
      lastSharedGal.maxMins = p.maxMins;
      lastSharedGal.pin = p.pin;
    }
    io.emit('perms-updated', p);
  });

  socket.on('share-gallery', (d) => {
    lastSharedGal = d;
    io.emit('gallery-shared', d);
  });

  socket.on('send-file', (data) => {
    if (data.targetId && data.targetId !== 'broadcast') {
      io.to(data.targetId).emit('receive-file', data);
    } else {
      socket.broadcast.emit('receive-file', data);
    }
  });

  socket.on('broadcast-live', (d) => { currentLiveStream = d; socket.broadcast.emit('live-now', d); });
  socket.on('request-live', () => { if (currentLiveStream) socket.emit('live-now', currentLiveStream); });
  socket.on('stop-live', () => { currentLiveStream = null; socket.broadcast.emit('live-stopped'); });

  socket.on('chat-msg', (d) => {
    const p = { from: d.from || 'مستخدم', text: d.text, isPrivate: d.to !== 'all' };
    if (d.to === 'all') io.emit('chat-receive', p);
    else {
      io.to(d.to).emit('chat-receive', p);
      socket.emit('chat-receive', p);
    }
  });

  socket.on('cam-request', (d) => socket.broadcast.emit('cam-incoming', { fromId: socket.id, fromName: d.fromName || 'هاتف' }));
  socket.on('cam-sig', (d) => io.to(d.toId).emit('cam-sig', { fromId: socket.id, sig: d.sig }));
  socket.on('cam-stop', () => socket.broadcast.emit('cam-stop'));

  socket.on('disconnect', () => {
    devices = devices.filter(d => d.id !== socket.id);
    io.emit('devices-update', devices);
  });
});

let generatedCodes={};let appPrices={mo:30,yr:50};io.on('connection',(socket)=>{socket.emit('prices-updated',appPrices);socket.on('register-code',c=>{generatedCodes[c.code]={type:c.type,usedBy:null};});socket.on('update-prices',p=>{appPrices=p;io.emit('prices-updated',appPrices);});socket.on('redeem-code',(d,cb)=>{const code=(d.code||"").trim().toUpperCase();const dev=d.deviceId||"dev";const rec=generatedCodes[code];if(rec){if(rec.usedBy&&rec.usedBy!==dev)return cb({ok:false,msg:"⛔ هذا الكود مستخدم مسبقاً على هاتف آخر!"});rec.usedBy=dev;return cb({ok:true,type:rec.type});}if(/^ALHARF-(MO|YR|FR)-[A-Z0-9]{4,}$/.test(code)){generatedCodes[code]={type:code.includes("-YR-")?"سنوي":(code.includes("-MO-")?"شهري":"تجريبي"),usedBy:dev};return cb({ok:true,type:generatedCodes[code].type});}cb({ok:false,msg:"❌ الرجاء إدخال كود تفعيل صحيح!"});});});

const os = require("os");


app.get('/lan-url', (req, res) => {
  const nets = os.networkInterfaces();
  let bestIp = '127.0.0.1';
  for (const name of Object.keys(nets)) {
    for (const net of nets[name]) {
      if (net.family === 'IPv4' && !net.internal) {
        if (name.includes('wlan') || name.includes('ap') || name.includes('swlan')) {
          bestIp = net.address;
          break;
        }
        bestIp = net.address;
      }
    }
  }
  const fullUrl = 'http://' + bestIp + ':3000';
  res.type('text/plain').send(fullUrl);
});



app.use(express.json());
app.post("/api/redeem", (req, res) => {
  const { code, deviceId } = req.body || {};
  const cleanCode = (code || "").trim().toUpperCase();
  const dbPath = path.join(__dirname, "codes_db.json");
  let db = {};
  try { db = JSON.parse(fs.readFileSync(dbPath, "utf8")); } catch(e) {}

  if (!db[cleanCode]) {
    if (/^ALHARF-(MO|YR|FR)-[A-Z0-9]+$/.test(cleanCode)) {
      const t = cleanCode.includes("-YR-") ? "سنوي" : (cleanCode.includes("-MO-") ? "شهري" : "تجريبي");
      db[cleanCode] = { type: t, deviceId: deviceId };
      fs.writeFileSync(dbPath, JSON.stringify(db, null, 2));
      return res.json({ ok: true, type: t });
    }
    return res.json({ ok: false, msg: "❌ كود التفعيل غير صحيح!" });
  }
  if (db[cleanCode].deviceId && db[cleanCode].deviceId !== deviceId) {
    return res.json({ ok: false, msg: "⚠️ هذا الكود مستخدم ومربوط بهاتف آخر بالفعل!" });
  }
  db[cleanCode].deviceId = deviceId;
  fs.writeFileSync(dbPath, JSON.stringify(db, null, 2));
  return res.json({ ok: true, type: db[cleanCode].type });
});

server.listen(3000, '0.0.0.0', () => console.log('✅ Ready on http://192.168.1.107:3000'));
