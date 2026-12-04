import { createServer } from "node:http";
import { readFile } from "node:fs/promises";
import { randomBytes } from "node:crypto";
import { WebSocket, WebSocketServer } from "ws";

const port = Number(process.env.PORT) || 10000;
const peers = new Set();
const httpServer = createServer(async (req, res) => {
  const pathname = new URL(req.url || "/", "http://localhost").pathname;
  if (pathname === "/health") {
    res.writeHead(200, { "content-type": "text/plain; charset=utf-8", "cache-control": "no-store" });
    res.end("ok");
    return;
  }
  if (pathname === "/tb-lan.json") {
    res.writeHead(200, { "content-type": "application/json; charset=utf-8", "cache-control": "no-store" });
    res.end(JSON.stringify({ lan: true, addresses: [], port }));
    return;
  }
  if (pathname !== "/" && pathname !== "/index.html") {
    res.writeHead(404, { "content-type": "text/plain; charset=utf-8" });
    res.end("Not found");
    return;
  }
  try {
    const page = await readFile(new URL("./index.html", import.meta.url));
    res.writeHead(200, {
      "content-type": "text/html; charset=utf-8",
      "cache-control": "no-cache",
      "x-content-type-options": "nosniff"
    });
    res.end(page);
  } catch {
    res.writeHead(500, { "content-type": "text/plain; charset=utf-8" });
    res.end("Game page is missing");
  }
});

const wss = new WebSocketServer({ noServer: true, maxPayload: 16 * 1024 });
httpServer.on("upgrade", (req, socket, head) => {
  if (new URL(req.url || "/", "http://localhost").pathname !== "/ws") {
    socket.destroy();
    return;
  }
  wss.handleUpgrade(req, socket, head, ws => wss.emit("connection", ws, req));
});

function send(peer, message) {
  if (peer.ws.readyState === WebSocket.OPEN) peer.ws.send(JSON.stringify(message));
}
function broadcast(message, except = null) {
  for (const peer of peers) if (peer !== except && peer.joined) send(peer, message);
}

wss.on("connection", ws => {
  const peer = { id: randomBytes(4).toString("hex"), ws, joined: false, presence: null };
  peers.add(peer);
  ws.on("message", raw => {
    let message;
    try { message = JSON.parse(raw.toString()); } catch { return; }
    if (message?.t === "join" && message.r === "lobby") {
      peer.joined = true;
      send(peer, { t: "id", id: peer.id });
      for (const other of peers) {
        if (other !== peer && other.joined && other.presence) send(peer, { t: "p", id: other.id, d: other.presence });
      }
      return;
    }
    if (message?.t === "p" && peer.joined && message.r === "lobby" && message.d && typeof message.d === "object") {
      peer.presence = message.d;
      broadcast({ t: "p", id: peer.id, d: peer.presence }, peer);
    }
  });
  ws.on("close", () => {
    peers.delete(peer);
    if (peer.joined) broadcast({ t: "x", id: peer.id });
  });
});

httpServer.listen(port, "0.0.0.0", () => console.log(`Threadbound listening on ${port}`));
