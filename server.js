const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const fs = require('fs');
const path = require('path');

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

const DATA_FILE = path.join(__dirname, 'tasks_data.json');
const PORT = process.env.PORT || 3000;

function loadData() {
  try {
    if (fs.existsSync(DATA_FILE)) {
      return JSON.parse(fs.readFileSync(DATA_FILE, 'utf8'));
    }
  } catch (e) {}
  return {
    tasks: [],
    categories: ['Morgenroutine', 'Tagesroutine', 'Mittagsroutine', 'Sonderaufgaben'],
    days: ['Montag', 'Dienstag', 'Mittwoch', 'Donnerstag', 'Freitag', 'Samstag'],
    users: {}
  };
}

function saveData(data) {
  try { fs.writeFileSync(DATA_FILE, JSON.stringify(data, null, 2), 'utf8'); } catch(e) {}
}

let appData = loadData();

function broadcast(message, excludeWs = null) {
  const payload = JSON.stringify(message);
  wss.clients.forEach(client => {
    if (client !== excludeWs && client.readyState === WebSocket.OPEN) {
      client.send(payload);
    }
  });
}

wss.on('connection', (ws) => {
  ws.send(JSON.stringify({ type: 'full_state', data: appData }));

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }
    switch (msg.type) {
      case 'update_state':
        appData = msg.data;
        saveData(appData);
        broadcast({ type: 'full_state', data: appData }, ws);
        break;
      case 'heartbeat':
        if (msg.user && msg.color) {
          if (!appData.users) appData.users = {};
          appData.users[msg.user] = { color: msg.color, lastSeen: Date.now() };
          saveData(appData);
          broadcast({ type: 'full_state', data: appData });
        }
        break;
    }
  });
});

app.use(express.static(path.join(__dirname, 'public')));
app.get('*', (req, res) => res.sendFile(path.join(__dirname, 'public', 'index.html')));

server.listen(PORT, '0.0.0.0', () => {
  const interfaces = require('os').networkInterfaces();
  let localIP = 'localhost';
  Object.values(interfaces).forEach(iface => {
    (iface||[]).forEach(detail => {
      if (detail.family === 'IPv4' && !detail.internal) localIP = detail.address;
    });
  });
  console.log(`\n🗂  Team Tasks läuft!\n   Lokal:    http://localhost:${PORT}\n   Netzwerk: http://${localIP}:${PORT}\n`);
});
