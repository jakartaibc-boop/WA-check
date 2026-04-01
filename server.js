// ─── WhatsApp Bulk Verifier — Server ───
const express = require('express');
const multer = require('multer');
const path = require('path');
const fs = require('fs');
const readline = require('readline');
const QRCode = require('qrcode');
const { Client, LocalAuth } = require('whatsapp-web.js');

const app = express();
const PORT = process.env.PORT || 3000;

// ─── Ensure directories ───
const UPLOAD_DIR = path.join(__dirname, 'uploads');
const RESULTS_DIR = path.join(__dirname, 'results');
[UPLOAD_DIR, RESULTS_DIR].forEach(d => { if (!fs.existsSync(d)) fs.mkdirSync(d, { recursive: true }); });

// ─── Multer config ───
const upload = multer({
  dest: UPLOAD_DIR,
  limits: { fileSize: 50 * 1024 * 1024 }, // 50 MB
  fileFilter: (_req, file, cb) => {
    const ext = path.extname(file.originalname).toLowerCase();
    if (['.csv', '.txt'].includes(ext)) cb(null, true);
    else cb(new Error('Only .csv and .txt files are accepted'));
  }
});

// ─── Serve static frontend ───
app.use(express.static(path.join(__dirname, 'public')));

// ─── WhatsApp client state ───
let waClient = null;
let waReady = false;
let latestQR = null;
const qrClients = [];        // SSE clients for /qr
const streamClients = [];    // SSE clients for /stream

// ─── Processing state ───
let processing = false;
let counters = { total: 0, yes: 0, no: 0 };
let resultsFile = '';

// ─── Helper: random int in range [min, max] ───
function randInt(min, max) {
  return Math.floor(Math.random() * (max - min + 1)) + min;
}

// ─── Helper: async sleep ───
function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

// ─── Initialize WhatsApp client ───
function initWhatsApp() {
  waClient = new Client({
    authStrategy: new LocalAuth({ dataPath: path.join(__dirname, '.wwebjs_auth') }),
    puppeteer: {
      headless: true,
      executablePath: process.env.PUPPETEER_EXECUTABLE_PATH || undefined,
      args: [
        '--no-sandbox',
        '--disable-setuid-sandbox',
        '--disable-dev-shm-usage',
        '--disable-accelerated-2d-canvas',
        '--no-first-run',
        '--disable-gpu'
      ]
    }
  });

  waClient.on('qr', async (qr) => {
    console.log('[WA] QR received');
    try {
      latestQR = await QRCode.toDataURL(qr, { width: 280, margin: 2 });
      qrClients.forEach(res => {
        res.write(`data: ${JSON.stringify({ type: 'qr', data: latestQR })}\n\n`);
      });
    } catch (err) {
      console.error('[WA] QR generation error:', err);
    }
  });

  waClient.on('ready', () => {
    console.log('[WA] Client is ready!');
    waReady = true;
    latestQR = null;
    qrClients.forEach(res => {
      res.write(`data: ${JSON.stringify({ type: 'authenticated' })}\n\n`);
    });
  });

  waClient.on('authenticated', () => {
    console.log('[WA] Authenticated');
  });

  waClient.on('auth_failure', (msg) => {
    console.error('[WA] Auth failure:', msg);
    waReady = false;
  });

  waClient.on('disconnected', (reason) => {
    console.log('[WA] Disconnected:', reason);
    waReady = false;
  });

  waClient.initialize();
  console.log('[WA] Initializing client...');
}

// ─── SSE: QR Code stream ───
app.get('/qr', (req, res) => {
  res.writeHead(200, {
    'Content-Type': 'text/event-stream',
    'Cache-Control': 'no-cache',
    'Connection': 'keep-alive'
  });
  res.write('\n');

  // If already authenticated, tell immediately
  if (waReady) {
    res.write(`data: ${JSON.stringify({ type: 'authenticated' })}\n\n`);
  } else if (latestQR) {
    // Send existing QR if available
    res.write(`data: ${JSON.stringify({ type: 'qr', data: latestQR })}\n\n`);
  }

  qrClients.push(res);
  req.on('close', () => {
    const idx = qrClients.indexOf(res);
    if (idx !== -1) qrClients.splice(idx, 1);
  });
});

// ─── SSE: Results stream ───
app.get('/stream', (req, res) => {
  res.writeHead(200, {
    'Content-Type': 'text/event-stream',
    'Cache-Control': 'no-cache',
    'Connection': 'keep-alive'
  });
  res.write('\n');

  // Send current state
  res.write(`data: ${JSON.stringify({ type: 'init', counters, processing })}\n\n`);

  streamClients.push(res);
  req.on('close', () => {
    const idx = streamClients.indexOf(res);
    if (idx !== -1) streamClients.splice(idx, 1);
  });
});

// ─── Broadcast result to all stream clients ───
function broadcastResult(msisdn, registered) {
  const payload = JSON.stringify({
    type: 'result',
    msisdn,
    registered,
    counters
  });
  streamClients.forEach(res => {
    res.write(`data: ${payload}\n\n`);
  });
}

// ─── Broadcast status updates ───
function broadcastStatus(statusType, data = {}) {
  const payload = JSON.stringify({ type: statusType, ...data });
  streamClients.forEach(res => {
    res.write(`data: ${payload}\n\n`);
  });
}

// ─── Upload & Process ───
app.post('/upload', upload.single('file'), async (req, res) => {
  if (!waReady) {
    return res.status(400).json({ error: 'WhatsApp client is not ready. Please scan QR code first.' });
  }
  if (processing) {
    return res.status(400).json({ error: 'A verification job is already in progress.' });
  }
  if (!req.file) {
    return res.status(400).json({ error: 'No file uploaded.' });
  }

  // Reset counters
  counters = { total: 0, yes: 0, no: 0 };
  processing = true;

  // Prepare results file
  const timestamp = Date.now();
  resultsFile = path.join(RESULTS_DIR, `results_${timestamp}.csv`);
  fs.writeFileSync(resultsFile, 'MSISDN,WhatsApp\n', 'utf8');

  res.json({ success: true, message: 'Processing started.' });

  // Process in background
  processFile(req.file.path).catch(err => {
    console.error('[Process] Error:', err);
    processing = false;
    broadcastStatus('error', { message: err.message });
  });
});

// ─── Process file line by line (memory-safe) ───
async function processFile(filePath) {
  const fileStream = fs.createReadStream(filePath, 'utf8');
  const rl = readline.createInterface({ input: fileStream, crlfDelay: Infinity });

  const numbers = [];
  for await (const line of rl) {
    const cleaned = line.trim().replace(/[",\s]/g, '');
    // Accept lines that look like phone numbers (digits, optionally starting with +)
    if (/^\+?\d{7,15}$/.test(cleaned)) {
      numbers.push(cleaned);
    }
  }

  // Clean up uploaded file
  fs.unlink(filePath, () => { });

  console.log(`[Process] Found ${numbers.length} numbers to check.`);
  broadcastStatus('started', { totalNumbers: numbers.length });

  for (let i = 0; i < numbers.length; i++) {
    const msisdn = numbers[i];

    try {
      // Format for WhatsApp: number@c.us
      const chatId = msisdn.replace(/^\+/, '') + '@c.us';
      const isRegistered = await waClient.isRegisteredUser(chatId);
      const result = isRegistered ? 'Y' : 'N';

      // Update counters
      counters.total++;
      if (isRegistered) counters.yes++;
      else counters.no++;

      // Write result immediately to file (memory-safe)
      fs.appendFileSync(resultsFile, `${msisdn},${result}\n`);

      // Broadcast to SSE clients
      broadcastResult(msisdn, result);

      console.log(`[${counters.total}/${numbers.length}] ${msisdn} → ${result}`);
    } catch (err) {
      console.error(`[Process] Error checking ${msisdn}:`, err.message);
      counters.total++;

      fs.appendFileSync(resultsFile, `${msisdn},ERROR\n`);
      broadcastResult(msisdn, 'ERROR');
    }

    // ─── Anti-Ban Delays ───
    // Micro-delay: 8–15 seconds between each number
    if (i < numbers.length - 1) {
      const microDelay = randInt(8000, 15000);
      broadcastStatus('delay', { delayType: 'micro', delayMs: microDelay, nextIndex: i + 2 });
      await sleep(microDelay);

      // Batch-delay: after every 50 numbers, pause 2–5 minutes
      if ((i + 1) % 50 === 0) {
        const batchDelay = randInt(120000, 300000);
        const batchMinutes = (batchDelay / 60000).toFixed(1);
        console.log(`[Process] Batch pause: ${batchMinutes} min after ${i + 1} numbers`);
        broadcastStatus('delay', { delayType: 'batch', delayMs: batchDelay, batchNumber: Math.floor((i + 1) / 50) });
        await sleep(batchDelay);
      }
    }
  }

  processing = false;
  broadcastStatus('complete', { counters });
  console.log('[Process] Verification complete.', counters);
}

// ─── Status endpoint ───
app.get('/status', (_req, res) => {
  res.json({
    waReady,
    processing,
    counters,
    hasResults: !!resultsFile && fs.existsSync(resultsFile)
  });
});

// ─── Export CSV ───
app.get('/export', (_req, res) => {
  if (!resultsFile || !fs.existsSync(resultsFile)) {
    return res.status(404).json({ error: 'No results file available yet.' });
  }
  res.download(resultsFile, 'whatsapp_results.csv');
});

// ─── Start server ───
app.listen(PORT, () => {
  console.log(`\n🚀 WhatsApp Bulk Verifier running at http://localhost:${PORT}\n`);
  initWhatsApp();
});
