# Khammen Kalmeti — Node.js room server

This is the first server layer for replacing browser-to-browser / database-polling room transport with a persistent WebSocket connection.

## Run locally
1. Install Node.js 20 or newer.
2. In this folder run: `npm install`
3. Run: `npm start`
4. Check `http://localhost:3000/health`

## Deploy
Deploy this folder to a Node.js host that supports persistent WebSocket connections. Set the `PORT` environment variable if your host requires it. The public server URL must be HTTPS/WSS.

## WebSocket protocol
Connect to `wss://YOUR-SERVER/` then send JSON:
- Host: `{"type":"create_room","code":"ABCDE"}`
- Guest: `{"type":"join_room","code":"ABCDE"}`
- Send a game packet: `{"type":"game_data","data":{"t":"act","a":{"t":"ready"}}}`
- Leave: `{"type":"leave_room"}`
- Keepalive: `{"type":"heartbeat"}`

Server events include `room_created`, `room_joined`, `peer_joined`, `game_data`, `peer_left`, `room_closed`, `heartbeat_ack`, and `error`.

## Important limitation
This server currently secures room allocation and transports packets through the server. The existing HTML game still contains its older MatchPeer transport and browser-side game rules. It must be integrated with this protocol in a separate, tested HTML update before players can use this server.

Also, server-mediated transport alone does not make results cheat-proof: the game rules and scoring must move to server-side validation before match results can be considered trusted.
