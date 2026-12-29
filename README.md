# CRATER CREW — Privacy-First Room-Code Relay Server

Lightweight WebSocket relay that connects up to 4 players (`MAX_PLAYERS = 4`) using 6-character Room Codes (e.g. `K7M-4XP`). No player IP addresses are ever displayed, shared, or logged, and no router port forwarding is required.

## Run Locally

```bash
npm install
npm start
```

Default listen port is `8765` (override via `PORT=8765`). Health check is available at `GET /health`.

## Free Cloud Deployment

### Render
1. Push `relay-server/` (or use `render.yaml` Blueprint) to a Git repository.
2. Create a **Web Service** on Render pointing to `relay-server/` with build command `npm install` and start command `npm start`.
3. Use `wss://<your-service>.onrender.com` as the Relay URL in-game (or set it as `SettingsManager.DEFAULT_RELAY_URL`).

### Fly.io
```bash
fly launch --no-deploy
fly deploy
```
Use `wss://<your-app>.fly.dev`.

### Railway
Create a new Railway project from `relay-server/`, let it detect `Dockerfile` or `package.json`, and use `wss://<your-domain>.up.railway.app`.
