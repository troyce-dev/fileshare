# FileShare

Drop in a video, send your friend the link, and they
download it directly from your browser over an encrypted WebRTC connection. The file is never stored on a server.

- **Both pages must stay open** until the transfer finishes. If the connection drops, it reconnects and carries on
  from the same byte. Reloading either page starts over.
- **Any size:** data is written to the friend's disk as it arrives, never held in memory. Chrome and Edge on a computer
  save straight to a chosen folder. Other browsers use private browser storage first, then *Save to this device*, which
  needs room for two copies.
- **Speed:** a transfer runs over up to 16 connections at once (8 when either end is a phone), because a single browser
  connection slows right down whenever a network drops a packet. The sender's upload speed is still the ceiling.
- **Avoid private windows** when receiving: browsers can cap their storage at around 1 GB.
- **Anyone with the link** can download while the sender's page is open. Links are random and stop working when it closes.
- **Connection service:** the free public PeerJS service introduces the two browsers. Some school and work networks
  block direct connections, and the fix is a TURN relay. Set these when building:
  - `VITE_ICE_SERVERS`: JSON list, e.g. `[{"urls":"turn:turn.example.com:3478","username":"u","credential":"p"}]`.
    Values are visible to visitors, so use limited credentials.
  - `VITE_PEER_SERVER`: your own [PeerServer](https://github.com/peers/peerjs-server), e.g. `https://peer.example.com/`.

The protocol is in `src/transfer.ts`, with tests in `tests/transfer.test.ts`. `src/lanes.ts` opens the extra connections.

## Develop

```bash
npm install
npm run dev      # http://localhost:5173
npm test
npm run build    # outputs dist/
```

## Deploy

It's a static site, and any HTTPS host works. HTTPS is required for saving large files.

- **GitHub Pages:** in **Settings → Pages**, set **Source** to **GitHub Actions**. Every push to `main` then tests, builds
  and publishes the site (`.github/workflows/pages.yml`). The repository must be public, or on a paid GitHub plan.
  Set `VITE_ICE_SERVERS` and `VITE_PEER_SERVER` under **Settings → Secrets and variables → Actions → Variables**.
- **Netlify:** connect the repository. `netlify.toml` has the settings.
