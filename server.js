/**
 * SyncVid — Signaling & Room Coordinator
 * Render Free Tier compatible. Stateless rooms stored in memory.
 */

const express = require("express");
const http = require("http");
const { Server } = require("socket.io");
const cors = require("cors");

const app = express();
const server = http.createServer(app);

const io = new Server(server, {
  cors: {
    origin: "*", // Replace with your Netlify URL in production: "https://your-site.netlify.app"
    methods: ["GET", "POST"],
  },
});

// In-memory room state
// Structure: { [roomId]: { sockets: Set<string>, hashes: Map<socketId, hash>, state: { status, timestamp, updatedAt } } }
const rooms = new Map();

function getOrCreateRoom(roomId) {
  if (!rooms.has(roomId)) {
    rooms.set(roomId, {
      sockets: new Set(),
      hashes: new Map(),
      state: null,
    });
  }
  return rooms.get(roomId);
}

function cleanupRoom(roomId) {
  const room = rooms.get(roomId);
  if (room && room.sockets.size === 0) {
    rooms.delete(roomId);
    console.log(`[Room] Cleaned up empty room: ${roomId}`);
  }
}

// Health check endpoint (also used by Render's health monitor)
app.get("/health", (req, res) => {
  res.json({
    status: "ok",
    rooms: rooms.size,
    uptime: process.uptime(),
    timestamp: Date.now(),
  });
});

app.get("/", (req, res) => {
  res.json({ service: "SyncVid Signaling Server", version: "1.0.0" });
});

io.on("connection", (socket) => {
  console.log(`[Connect] Socket: ${socket.id}`);
  let currentRoomId = null;

  // ─── Join Room ────────────────────────────────────────────────────────────
  socket.on("room:join", ({ roomId }) => {
    if (!roomId || typeof roomId !== "string") return;

    // Sanitize roomId
    const sanitizedRoomId = roomId.replace(/[^a-zA-Z0-9-_]/g, "").slice(0, 64);
    if (!sanitizedRoomId) return;

    currentRoomId = sanitizedRoomId;
    const room = getOrCreateRoom(sanitizedRoomId);

    // Max 2 users per room
    if (room.sockets.size >= 2) {
      socket.emit("room:full", { message: "This room already has 2 participants." });
      return;
    }

    room.sockets.add(socket.id);
    socket.join(sanitizedRoomId);

    const peerCount = room.sockets.size;
    console.log(`[Room:${sanitizedRoomId}] ${socket.id} joined. Members: ${peerCount}`);

    // Notify the joining socket
    socket.emit("room:joined", {
      roomId: sanitizedRoomId,
      peerCount,
      isFirstInRoom: peerCount === 1,
    });

    // Notify others in the room
    socket.to(sanitizedRoomId).emit("room:peer_joined", {
      peerCount,
    });

    // If the room already has a video state, send it to the new joiner
    if (room.state) {
      // Calculate adjusted timestamp based on elapsed time
      let adjustedTimestamp = room.state.timestamp;
      if (room.state.status === "playing") {
        const elapsed = (Date.now() - room.state.updatedAt) / 1000;
        adjustedTimestamp = room.state.timestamp + elapsed;
      }
      socket.emit("video:state_sync", {
        status: room.state.status,
        timestamp: adjustedTimestamp,
      });
    }
  });

  // ─── Video Hash Verification ──────────────────────────────────────────────
  socket.on("video:hash", ({ hash }) => {
    if (!currentRoomId) return;
    if (typeof hash !== "string" || hash.length !== 64) return;

    const room = rooms.get(currentRoomId);
    if (!room) return;

    room.hashes.set(socket.id, hash);
    console.log(`[Room:${currentRoomId}] Hash received from ${socket.id}`);

    // If both users have submitted hashes, compare them
    if (room.hashes.size === 2) {
      const hashValues = Array.from(room.hashes.values());
      const match = hashValues[0] === hashValues[1];

      io.to(currentRoomId).emit("video:hash_result", {
        match,
        message: match
          ? "Video files verified. Files match."
          : "Warning: Video files do not match. Syncing may be inaccurate.",
      });

      console.log(`[Room:${currentRoomId}] Hash comparison: ${match ? "MATCH" : "MISMATCH"}`);
    }
  });

  // ─── Video State Sync ─────────────────────────────────────────────────────
  socket.on("video:state", ({ status, timestamp }) => {
    if (!currentRoomId) return;
    if (!["playing", "paused", "seeking"].includes(status)) return;
    if (typeof timestamp !== "number" || timestamp < 0) return;

    const room = rooms.get(currentRoomId);
    if (!room) return;

    // Update room state
    room.state = { status, timestamp, updatedAt: Date.now() };

    // Broadcast to peer only (not back to sender)
    socket.to(currentRoomId).emit("video:state", {
      status,
      timestamp,
    });

    console.log(`[Room:${currentRoomId}] State from ${socket.id}: ${status} @ ${timestamp.toFixed(2)}s`);
  });

  // ─── Drift Sync Request ───────────────────────────────────────────────────
  socket.on("video:drift_ping", ({ timestamp }) => {
    if (!currentRoomId) return;
    if (typeof timestamp !== "number") return;

    // Broadcast current timestamp to peer so they can measure drift
    socket.to(currentRoomId).emit("video:drift_pong", {
      timestamp,
      sentAt: Date.now(),
    });
  });

  // ─── Disconnect ───────────────────────────────────────────────────────────
  socket.on("disconnect", (reason) => {
    console.log(`[Disconnect] Socket: ${socket.id} — Reason: ${reason}`);

    if (currentRoomId) {
      const room = rooms.get(currentRoomId);
      if (room) {
        room.sockets.delete(socket.id);
        room.hashes.delete(socket.id);

        // Notify remaining peer
        socket.to(currentRoomId).emit("room:peer_left", {
          peerCount: room.sockets.size,
        });

        console.log(`[Room:${currentRoomId}] ${socket.id} left. Members: ${room.sockets.size}`);
        cleanupRoom(currentRoomId);
      }
    }
  });
});

const PORT = process.env.PORT || 3001;
server.listen(PORT, () => {
  console.log(`\n🎬 SyncVid Signaling Server running on port ${PORT}`);
  console.log(`   Health check: http://localhost:${PORT}/health\n`);
});
