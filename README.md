# Color Wars v3 — FastAPI WebSocket Multiplayer Server

Lightweight real-time WebSocket server for **Online Quick Match (with 10s Bot Backfill)** and **Private Friend Rooms**.

## Quick Local Run
```bash
pip install -r requirements.txt
uvicorn server:app --host 0.0.0.0 --port 8080
```
Health check: `http://localhost:8080/health`  
WebSocket endpoint: `ws://localhost:8080/ws`

## Production Deployment (HTTPS / WSS Required for CrazyGames)
CrazyGames iframes require `wss://` (SSL). Deploy on **Oracle Cloud VM + Nginx/Caddy**, **Render**, or **Railway**:

### Nginx Reverse Proxy Snippet
```nginx
location /ws {
    proxy_pass http://127.0.0.1:8080/ws;
    proxy_http_version 1.1;
    proxy_set_header Upgrade $http_upgrade;
    proxy_set_header Connection "upgrade";
    proxy_set_header Host $host;
    proxy_read_timeout 3600s;
}
```
Then set `SERVER_URL: "wss://your-domain.com/ws"` inside `js/config.js` in the game client.
