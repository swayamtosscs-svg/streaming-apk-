const fs = require('fs');
const path = require('path');
const express = require('express');
const https = require('https');
const WebSocket = require('ws');
const { Server } = require("socket.io");

const app = express();
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

const options = {
  key: fs.readFileSync(path.join(__dirname, 'key.pem')),
  cert: fs.readFileSync(path.join(__dirname, 'cert.pem'))
};

const server = https.createServer(options, app);
const wss = new WebSocket.Server({ server });
const io = new Server(server);

const rooms = new Map();
const chatMessages = []; // Store chat messages
let currentPort = 8443; // Track the current port

function send(ws, data) {
  try { ws.send(JSON.stringify(data)); } catch(e) {}
}

wss.on('connection', ws => {
  ws.room = null;
  ws.role = "viewer";
  ws.id = Math.random().toString(36).substr(2,9); // unique id for each socket

  ws.on('message', msg => {
    let data;
    try { data = JSON.parse(msg); } catch(e){ return; }

    if(data.type === "join"){
      ws.room = data.room || "default";
      ws.role = data.role || "viewer";

      if(!rooms.has(ws.room)) rooms.set(ws.room,new Set());
      rooms.get(ws.room).add(ws);

      // notify broadcaster when a new viewer arrives
      if(ws.role === "viewer"){
        const set = rooms.get(ws.room);
        set.forEach(client=>{
          if(client.role === "broadcaster"){
            send(client,{ type:"new-peer", id:ws.id });
          }
        });
      }
      return;
    }

    // Forward all other signals (offer/answer/ice)
    if(ws.room){
      const set = rooms.get(ws.room) || new Set();
      set.forEach(client=>{
        if(client !== ws && client.readyState === WebSocket.OPEN){
          send(client,{ ...data, from: ws.id });
        }
      });
    }
  });

  ws.on('close', ()=>{
    if(ws.room){
      const set = rooms.get(ws.room);
      if(set){ set.delete(ws); }
    }
  });
});

// REST API Endpoints

// Get all rooms
app.get('/api/rooms', (req, res) => {
  const roomList = Array.from(rooms.keys()).map(roomName => ({
    name: roomName,
    viewerCount: rooms.get(roomName) ? rooms.get(roomName).size : 0,
    broadcasters: Array.from(rooms.get(roomName) || []).filter(ws => ws.role === 'broadcaster').length,
    viewers: Array.from(rooms.get(roomName) || []).filter(ws => ws.role === 'viewer').length
  }));
  res.json({ rooms: roomList });
});

// Create a new room
app.post('/api/rooms', (req, res) => {
  const { roomName } = req.body;
  if (!roomName) {
    return res.status(400).json({ error: 'Room name is required' });
  }
  
  if (rooms.has(roomName)) {
    return res.status(409).json({ error: 'Room already exists' });
  }
  
  rooms.set(roomName, new Set());
  res.json({ message: 'Room created successfully', roomName });
});

// Get room details
app.get('/api/rooms/:roomName', (req, res) => {
  const { roomName } = req.params;
  const room = rooms.get(roomName);
  
  if (!room) {
    return res.status(404).json({ error: 'Room not found' });
  }
  
  const viewers = Array.from(room).filter(ws => ws.role === 'viewer').map(ws => ({ id: ws.id }));
  const broadcasters = Array.from(room).filter(ws => ws.role === 'broadcaster').map(ws => ({ id: ws.id }));
  
  res.json({
    roomName,
    viewerCount: viewers.length,
    broadcasterCount: broadcasters.length,
    viewers,
    broadcasters
  });
});

// Join room as viewer/broadcaster
app.post('/api/rooms/:roomName/join', (req, res) => {
  const { roomName } = req.params;
  const { role = 'viewer' } = req.body;
  
  if (!rooms.has(roomName)) {
    rooms.set(roomName, new Set());
  }
  
  const room = rooms.get(roomName);
  const clientId = Math.random().toString(36).substr(2, 9);
  
  res.json({
    message: 'Join request successful',
    roomName,
    role,
    clientId,
    websocketUrl: `wss://localhost:${currentPort}`
  });
});

// Start streaming (broadcaster)
app.post('/api/rooms/:roomName/stream/start', (req, res) => {
  const { roomName } = req.params;
  const { broadcasterId } = req.body;
  
  if (!rooms.has(roomName)) {
    return res.status(404).json({ error: 'Room not found' });
  }
  
  res.json({
    message: 'Stream started successfully',
    roomName,
    broadcasterId,
    streamUrl: `wss://localhost:${currentPort}`
  });
});

// Stop streaming
app.post('/api/rooms/:roomName/stream/stop', (req, res) => {
  const { roomName } = req.params;
  const { broadcasterId } = req.body;
  
  if (!rooms.has(roomName)) {
    return res.status(404).json({ error: 'Room not found' });
  }
  
  res.json({
    message: 'Stream stopped successfully',
    roomName,
    broadcasterId
  });
});

// Get viewers in a room
app.get('/api/rooms/:roomName/viewers', (req, res) => {
  const { roomName } = req.params;
  const room = rooms.get(roomName);
  
  if (!room) {
    return res.status(404).json({ error: 'Room not found' });
  }
  
  const viewers = Array.from(room).filter(ws => ws.role === 'viewer').map(ws => ({
    id: ws.id,
    connected: ws.readyState === WebSocket.OPEN
  }));
  
  res.json({ viewers, count: viewers.length });
});

// Send chat message
app.post('/api/chat/message', (req, res) => {
  const { message, username, roomName } = req.body;
  
  if (!message || !username) {
    return res.status(400).json({ error: 'Message and username are required' });
  }
  
  const chatMessage = {
    id: Date.now(),
    message,
    username,
    roomName: roomName || 'default',
    timestamp: new Date().toISOString()
  };
  
  chatMessages.push(chatMessage);
  
  // Emit to Socket.IO clients
  io.emit('chatMessage', chatMessage);
  
  res.json({ message: 'Chat message sent successfully', chatMessage });
});

// Get chat messages
app.get('/api/chat/messages', (req, res) => {
  const { roomName, limit = 50 } = req.query;
  
  let messages = chatMessages;
  if (roomName) {
    messages = messages.filter(msg => msg.roomName === roomName);
  }
  
  messages = messages.slice(-limit);
  res.json({ messages });
});

// Get server status
app.get('/api/status', (req, res) => {
  const totalRooms = rooms.size;
  const totalConnections = Array.from(rooms.values()).reduce((sum, room) => sum + room.size, 0);
  
  res.json({
    status: 'running',
    port: currentPort,
    protocol: 'HTTPS',
    totalRooms,
    totalConnections,
    totalChatMessages: chatMessages.length,
    uptime: process.uptime()
  });
});

// Socket.IO connection for chat
io.on("connection", (socket) => {
  console.log("Chat user connected");

  // Listen for chat messages
  socket.on("chatMessage", (msg) => {
    // send message to all clients
    io.emit("chatMessage", msg);
  });

  socket.on("disconnect", () => {
    console.log("Chat user disconnected");
  });
});

// Function to start server on available port
function startServer(port = 8443) {
  // Set up error handler before attempting to listen
  server.on('error', (err) => {
    if (err.code === 'EADDRINUSE') {
      console.log(`Port ${port} is in use, trying port ${port + 1}`);
      startServer(port + 1);
    } else {
      console.error('Server error:', err);
    }
  });

  // Attempt to listen on the port
  server.listen(port, () => {
    currentPort = port; // Update the current port
    console.log(`HTTPS WebRTC server with chat listening on port ${port}`);
  });
}

startServer();
