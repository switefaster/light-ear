import { test } from "node:test";
import assert from "node:assert/strict";
import { deliveryLabel, capacityLabel, bitRate, buildTopology, linkTraffic, localRates } from "./topology.js";

test("relay totals exclude duplicate tunnel counts during a direct handoff", () => {
  const direct = {rx: 120, tx: 50, audio_rx: 100, audio_tx: 0};
  const circuit = {rx: 330, tx: 80, audio_rx: 300, audio_tx: 60};
  const socket = {rx: 356, tx: 90, audio_rx: 300, audio_tx: 60};
  const rates = localRates({
    peers: [{peer: "peer", relay: null, rates: direct}, {peer: "peer", relay: "server", rates: circuit}],
    relays: [{peer: "server", rates: socket}],
  });
  assert.deepEqual(rates.get("peer"), {rx: 450, tx: 130, audio_rx: 400, audio_tx: 60});
  assert.deepEqual(rates.get("server"), socket);
  assert.equal(rates.get("remote"), undefined);
  assert.equal(localRates(null).size, 0);
});

test("local rates do not create edges or change the layout", () => {
  const graph = buildTopology({rooms_by_peer: {me: null, other: null}, links: []},
    [{peer_id: "relay", kind: "rendezvous", direct_connections: 1}], "me", null);
  assert.equal(graph.nodes.get("relay").infrastructure, true);
  assert.equal(graph.nodes.get("other").reachable, false);
  assert.deepEqual(graph.adjacency.get("me"), ["relay"]);
  assert.equal(graph.links.length, 1);
});

test("a closed socket cannot keep a peer visible past directory expiry", () => {
  const neighbor = {peer_id: "neighbor", kind: "room", direct_connections: 1};
  const stale = {peer_id: "gone", kind: "room", direct_connections: 0, relayed_connections: 0,
    direct_address_count: 1, chat_subscribed: true};
  const snapshot = {
    rooms_by_peer: {neighbor: "room", gone: "room"},
    links: [{source: "gone", target: "me", direct: true, lanes: 3},
      {source: "neighbor", target: "gone", direct: true}],
  };
  // The socket list can change before the directory refreshes its link reports.
  for (const peers of [[neighbor], [neighbor, stale]]) {
    const graph = buildTopology(snapshot, peers, "me", "room");
    assert.deepEqual(graph.adjacency.get("me"), ["neighbor"]);
    assert.equal(graph.nodes.get("gone").reachable, true);
    assert.equal(graph.nodes.get("gone").peer, undefined);
    const expired = buildTopology({rooms_by_peer: {neighbor: "room"}, links: []}, peers, "me", "room");
    assert.equal(expired.nodes.has("gone"), false);
  }
  const reconnected = buildTopology(snapshot, [neighbor, {...stale, relayed_connections: 1}], "me", "room");
  const link = reconnected.links.find(l => l.source === "me" && l.target === "gone");
  assert.equal(link.direct, false);
  assert.equal(link.circuit, true);
  assert.equal(link.lanes, 3);
});

test("delivery and capacity distinguish bytes, bits and shortfall", () => {
  assert.equal(deliveryLabel({received_bps: 105472, required_bps: 192000, shortfall_kib_s: 85}),
    "Receiving 103 / 188 KiB/s · 85 KiB/s below required rate");
  assert.equal(deliveryLabel(null), "");
  assert.equal(capacityLabel(null), "Unknown");
  assert.equal(capacityLabel({capacity_bps: 2500000, used_bps: 1250000, configured: true}), "Configured 20 Mbps · 50% used");
});

test("decimal bit rates match common VPS units", () => {
  assert.equal(bitRate(0), "0 bps");
  assert.equal(bitRate(1500), "12 Kbps");
  assert.equal(bitRate(375000), "3 Mbps");
  assert.equal(bitRate(25000000), "200 Mbps");
});

test("relays have a dedicated left column and preserve connection state", () => {
  const relays = ["r3", "r1", "r2"].map(id => ({
    peer_id: id, kind: "rendezvous", direct_connections: id === "r2" ? 0 : 1,
  }));
  const peers = [...relays, {peer_id: "listener", kind: "room", relayed_connections: 1}];
  const snapshot = {
    rooms_by_peer: {listener: "room", remote: "room", offline: null},
    links: [{source: "listener", target: "remote", direct: true}],
  };
  const graph = buildTopology(snapshot, peers, "me", "room");
  const node = id => graph.nodes.get(id);
  for (const { peer_id } of relays) {
    assert.equal(node(peer_id).x, node("r1").x);
    assert.ok(node(peer_id).x < node("me").x);
  }
  assert.ok(node("r1").y < node("me").y && node("r3").y > node("me").y);
  assert.equal(node("r2").reachable, false);
  assert.equal(node("r3").reachable, true);
  assert.ok(node("me").x < node("listener").x && node("listener").x < node("remote").x);
  assert.ok(node("offline").x > node("me").x);
  assert.equal(node("offline").reachable, false);
  const reordered = buildTopology(snapshot, [...peers].reverse(), "me", "room");
  for (const [id, {x, y}] of graph.nodes) {
    assert.equal(reordered.nodes.get(id).x, x);
    assert.equal(reordered.nodes.get(id).y, y);
  }
});

test("rates sit on the midpoint of a local link in either direction", () => {
  const nodes = new Map([["relay", {x: 80, y: 32}], ["me", {x: 320, y: 112}], ["peer", {x: 560, y: 112}]]);
  const rates = new Map([["relay", {rx: 100, tx: 25}], ["peer", {rx: 80, tx: 0}]]);
  const traffic = (source, target) => linkTraffic({source, target}, nodes, "me", rates);
  assert.deepEqual(traffic("me", "relay"), {x: 200, y: 72, rates: rates.get("relay")});
  assert.deepEqual(traffic("relay", "me"), traffic("me", "relay"));
  assert.deepEqual(traffic("me", "peer"), {x: 440, y: 112, rates: rates.get("peer")});
  assert.equal(traffic("relay", "peer"), null);
  assert.equal(traffic("me", "unknown"), null);
});
