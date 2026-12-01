# ⚔️ SKYBRAWL — Cyber-Sky Arena Fighter (Cross-Device Remote Multiplayer)

A fast, cross-device (Phone & PC) Brawlhalla-style arena fighter — ready for **Netlify Drop** (100% static) or **Node.js** (`npm start`), with hybrid multi-transport remote multiplayer.

## Remote Multiplayer (Phone ↔ Phone, Phone ↔ PC, PC ↔ PC)
- **Built-in Multi-Transport Engine**:
  1. **Same-Origin WebSocket Relay (`/ws`)**: Zero-dependency Node.js WebSocket relay when hosted with `npm start` (Render, Railway, Fly.io, VPS, or LAN).
  2. **WebRTC P2P + TURN Relay**: PeerJS with multi-CDN loading (`unpkg` + `jsDelivr` fallback), Google & Cloudflare STUN, OpenRelay TURN (UDP/TCP/TURNS:443), and automatic signaling reconnect when switching apps on mobile (e.g. sharing via WhatsApp).
  3. **Cloud WSS Relay Fallback**: Built-in pure-JS MQTT-over-WSS relay with multi-broker auto-failover when direct P2P/TURN is blocked by strict mobile 4G/5G CGNAT or symmetric NAT.
- Create a room from Phone or PC, share the 6-character code or `?join=` invite link (or paste either the code or full link into the join box), and start when ready.

## 🚀 Deploy
- **Netlify Drop (Static)**: Drag and drop this folder (or just `index.html`) onto **Netlify Drop**.
- **Node.js Server (with `/ws` relay)**:
  ```bash
  npm start
  ```
