const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const fs = require('fs');
const path = require('path');

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

const PORT = process.env.PORT || 3000;
const DATA_FILE = path.join(__dirname, 'tasks_data.json');

// Dauerhafte Speicherung (Upstash Redis). Wenn die beiden Variablen gesetzt sind,
// werden die Daten dort gespeichert und gehen bei Neustarts NICHT mehr verloren.
const REDIS_URL = (process.env.UPSTASH_REDIS_REST_URL || '').replace(/\/+$/, '');
const REDIS_TOKEN = process.env.UPSTASH_REDIS_REST_TOKEN || '';
const DATA_KEY = process.env.DATA_KEY || 'team_tasks_data';
const USE_REDIS = !!(REDIS_URL && REDIS_TOKEN);

function defaults() {
  return {
    tasks: [],
    categories: ['Morgenroutine', 'Tagesroutine', 'Mittagsroutine', 'Sonderaufgaben'],
    days: ['Montag', 'Dienstag', 'Mittwoch', 'Donnerstag', 'Freitag', 'Samstag']
  };
}

function normalize(d) {
  const def = defaults();
  return {
    tasks: Array.isArray(d && d.tasks) ? d.tasks : def.tasks,
    categories: Array.isArray(d && d.categories) && d.categories.length ? d.categories : def.categories,
    days: Array.isArray(d && d.days) && d.days.length ? d.days : def.days
  };
}

async function redisCmd(cmd) {
  const res = await fetch(REDIS_URL, {
    method: 'POST',
    headers: { Authorization: 'Bearer ' + REDIS_TOKEN, 'Content-Type': 'application/json' },
    body: JSON.stringify(cmd)
  });
  const json = await res.json();
  if (!res.ok || json.error) throw new Error(json.error || ('HTTP ' + res.status));
  return json.result;
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function loadData() {
  if (USE_REDIS) {
    // Bei Fehlern mehrfach versuchen. Niemals mit leeren Daten starten, wenn
    // die gespeicherten Daten nur voruebergehend nicht erreichbar sind.
    let lastErr;
    for (let i = 1; i <= 6; i++) {
      try {
        const raw = await redisCmd(['GET', DATA_KEY]);
        return raw ? normalize(JSON.parse(raw)) : defaults();
      } catch (e) {
        lastErr = e;
        console.error('Laden aus Redis fehlgeschlagen (Versuch ' + i + '/6): ' + e.message);
        await sleep(2000);
      }
    }
    throw lastErr;
  }
  try {
    if (fs.existsSync(DATA_FILE)) return normalize(JSON.parse(fs.readFileSync(DATA_FILE, 'utf8')));
  } catch (e) {
    console.error('Laden aus Datei fehlgeschlagen: ' + e.message);
  }
  return defaults();
}

let appData = defaults();
const users = {}; // nur im Arbeitsspeicher (wer ist gerade online)

// Speichern mit kurzer Verzoegerung, damit schnelle Aenderungen zusammengefasst werden
let saveTimer = null;
let savePending = false;

async function writeNow() {
  savePending = false;
  const payload = JSON.stringify(appData);
  if (USE_REDIS) {
    for (let i = 1; i <= 3; i++) {
      try {
        await redisCmd(['SET', DATA_KEY, payload]);
        return;
      } catch (e) {
        console.error('Speichern in Redis fehlgeschlagen (Versuch ' + i + '/3): ' + e.message);
        await sleep(1000);
      }
    }
  } else {
    try { fs.writeFileSync(DATA_FILE, payload, 'utf8'); } catch (e) { console.error('Speichern fehlgeschlagen: ' + e.message); }
  }
}

function scheduleSave() {
  savePending = true;
  clearTimeout(saveTimer);
  saveTimer = setTimeout(writeNow, 400);
}

async function flushAndExit() {
  clearTimeout(saveTimer);
  if (savePending) await writeNow();
  process.exit(0);
}
process.on('SIGTERM', flushAndExit);
process.on('SIGINT', flushAndExit);

function fullState() {
  return { tasks: appData.tasks, categories: appData.categories, days: appData.days, users: users };
}

function broadcast(message, excludeWs) {
  const payload = JSON.stringify(message);
  wss.clients.forEach((client) => {
    if (client !== excludeWs && client.readyState === WebSocket.OPEN) client.send(payload);
  });
}

wss.on('connection', (ws) => {
  ws.send(JSON.stringify({ type: 'full_state', data: fullState() }));

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch (e) { return; }

    if (msg.type === 'update_state' && msg.data && Array.isArray(msg.data.tasks)) {
      appData = normalize(msg.data);
      scheduleSave();
      broadcast({ type: 'full_state', data: fullState() }, ws);
    }

    if (msg.type === 'heartbeat' && msg.user && msg.color) {
      users[msg.user] = { color: msg.color, lastSeen: Date.now() };
      // Lange nicht gesehene Nutzer aus dem Speicher entfernen
      const cutoff = Date.now() - 6 * 60 * 60 * 1000;
      Object.keys(users).forEach((n) => { if (users[n].lastSeen < cutoff) delete users[n]; });
      broadcast({ type: 'full_state', data: fullState() }, null);
    }
  });
});

app.use(express.static(path.join(__dirname, 'public')));
app.get('*', (req, res) => res.sendFile(path.join(__dirname, 'public', 'index.html')));

(async () => {
  try {
    appData = await loadData();
  } catch (e) {
    console.error('Start abgebrochen, Daten nicht erreichbar: ' + e.message);
    process.exit(1);
  }
  server.listen(PORT, '0.0.0.0', () => {
    console.log('Team Tasks laeuft auf Port ' + PORT);
    console.log(USE_REDIS
      ? 'Speicher: Upstash Redis (dauerhaft), Schluessel "' + DATA_KEY + '"'
      : 'Speicher: lokale Datei (geht bei Neustart auf Render Free verloren!)');
    console.log('Geladene Tasks: ' + appData.tasks.length);
  });
})();
