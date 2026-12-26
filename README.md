# FileShare

Drop in a video, send your friend the link, and they
download it directly from your browser over an encrypted WebRTC connection. The file is never stored on a server.

- **Both pages must stay open** until the transfer finishes. If the connection drops, it reconnects and carries on
  from the same byte. Reloading either page starts over.
- **Any size:** data is written to the friend's disk as it arrives, never held in memory. Chrome and Edge on a computer
  save straight to a chosen folder. Other browsers use private browser storage first, then *Save to this device*, which
  needs room for two copies.
- **Avoid private windows** when receiving: browsers can cap their storage at around 1 GB.
- **Anyone with the link** can download while the sender's page is open. Links are random and stop working when it closes.
- **Connection service:** the free public PeerJS service introduces the two browsers. Some school and work networks
  block direct connections, and the fix is a TURN relay. Set these when building:
  - `VITE_ICE_SERVERS`: JSON list, e.g. `[{"urls":"turn:turn.example.com:3478","username":"u","credential":"p"}]`.
    Values are visible to visitors, so use limited credentials.
  - `VITE_PEER_SERVER`: your own [PeerServer](https://github.com/peers/peerjs-server), e.g. `https://peer.example.com/`.

The protocol is in `src/transfer.ts`, with tests in `tests/transfer.test.ts`.

## Develop

```bash
npm install
npm run dev      # http://localhost:5173
npm test
npm run build    # outputs dist/
```

## Deploy

It's a static site. `netlify.toml` is included: connect the repository to Netlify and it builds and deploys.
Any HTTPS host works. HTTPS is required for saving large files.
