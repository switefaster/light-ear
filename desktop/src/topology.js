// The directory supplies remote edges. For this client's own edges, the socket
// counts include infrastructure and distinguish a parallel circuit from a direct link.
export function buildTopology(snapshot, peers, localId, activeRoom) {
  const nodes = new Map();
  const edges = new Map();
  const localReports = new Map();
  const key = (a, b) => a < b ? a + "/" + b : b + "/" + a;
  for (const [id, room] of Object.entries(snapshot?.rooms_by_peer ?? {})) {
    nodes.set(id, { id, room, directory: true });
  }
  nodes.set(localId, { id: localId, room: activeRoom, directory: true });
  for (const link of snapshot?.links ?? []) {
    const pair = key(link.source, link.target);
    // A signed report can lag a socket close. Keep its metrics only for live links.
    if (link.source === localId || link.target === localId) {
      localReports.set(pair, link);
    } else {
      edges.set(pair, { ...link, circuit: !link.direct });
    }
  }
  for (const peer of peers) {
    const id = peer.peer_id;
    const infrastructure = peer.kind === "rendezvous";
    const direct = peer.direct_connections > 0;
    const circuit = peer.relayed_connections > 0;
    if (!direct && !circuit && !infrastructure) continue;
    nodes.set(id, { ...nodes.get(id), id, peer, infrastructure });
    if (direct || circuit) {
      const pair = key(localId, id);
      edges.set(pair, { ...localReports.get(pair), source: localId, target: id, direct, circuit });
    }
  }
  const links = [...edges.values()];
  const adjacency = new Map([...nodes.keys()].map(id => [id, []]));
  for (const link of links) {
    adjacency.get(link.source).push(link.target);
    adjacency.get(link.target).push(link.source);
  }
  for (const neighbors of adjacency.values()) neighbors.sort();

  // Infrastructure has a separate column, including offline reservations.
  // Only peer links count towards the room graph's hop distances.
  const ids = [...nodes.keys()].sort();
  const relays = ids.filter(id => nodes.get(id).infrastructure);
  const placed = new Set(relays);
  const rowHeight = 80;
  const localGap = 240; // Room for a rate label on each link to this client.
  const localX = 80 + (relays.length ? localGap : 0);
  const peerX = localX + localGap;
  let width = 0;
  let height = 0;
  for (const root of [localId, ...ids]) {
    if (placed.has(root)) continue;
    placed.add(root);
    let level = [root];
    const columns = [];
    while (level.length) {
      columns.push(level);
      const next = [];
      for (const id of level) {
        for (const neighbor of adjacency.get(id)) {
          if (placed.has(neighbor)) continue;
          placed.add(neighbor);
          next.push(neighbor);
        }
      }
      level = next;
    }
    const local = root === localId;
    const band = Math.max(local ? relays.length : 0, ...columns.map(column => column.length)) * rowHeight;
    function place(column, x) {
      column.forEach((id, row) => Object.assign(nodes.get(id), {
        x,
        y: height + band / 2 + (row - (column.length - 1) / 2) * rowHeight - 8,
        reachable: local && (!nodes.get(id).infrastructure || adjacency.get(id).includes(localId)),
      }));
      width = Math.max(width, x + 80);
    }
    if (local && relays.length) place(relays, 80);
    // Keep disconnected peer components in separate bands on the peer side.
    columns.forEach((column, depth) => {
      const peerColumn = local ? depth - 1 : depth;
      place(column, peerColumn < 0 ? localX : peerX + peerColumn * 160);
    });
    height += band + 20;
  }
  return { nodes, links, adjacency, width, height: height - 20 };
}

export function linkTraffic(link, nodes, localId, rates) {
  const neighbor = link.source === localId ? link.target : link.target === localId ? link.source : null;
  const live = rates.get(neighbor);
  if (!live) return null;
  const a = nodes.get(localId), b = nodes.get(neighbor);
  return { x: (a.x + b.x) / 2, y: (a.y + b.y) / 2, rates: live };
}

// Relay totals already include their tunnels. A peer's logical routes
// are independent of that first-hop total.
export function localRates(traffic) {
  const rates = new Map();
  for (const route of traffic?.peers ?? []) {
    const sum = rates.get(route.peer) ?? {rx: 0, tx: 0, audio_rx: 0, audio_tx: 0};
    for (const key of Object.keys(sum)) sum[key] += route.rates[key];
    rates.set(route.peer, sum);
  }
  for (const relay of traffic?.relays ?? []) rates.set(relay.peer, relay.rates);
  return rates;
}

export function deliveryLabel(media) {
  if (!media?.required_bps) return "";
  const kib = n => Math.round(n / 1024);
  const rate = `Receiving ${kib(media.received_bps)} / ${kib(media.required_bps)} KiB/s`;
  return media.shortfall_kib_s ? rate + ` · ${media.shortfall_kib_s} KiB/s below required rate` : rate;
}

export function capacityLabel(report) {
  if (!report?.capacity_bps) return "Unknown";
  const source = report.configured ? "Configured" : "Observed peak";
  return `${source} ${bitRate(report.capacity_bps)} · ${Math.round(100 * report.used_bps / report.capacity_bps)}% used`;
}

export function bitRate(bytes) {
  const bits = bytes * 8;
  if (bits >= 1e6) return Number((bits / 1e6).toFixed(2)) + " Mbps";
  if (bits >= 1000) return Number((bits / 1000).toFixed(1)) + " Kbps";
  return bits + " bps";
}
