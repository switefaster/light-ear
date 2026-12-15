import React, { useEffect, useMemo, useRef, useState } from "react";
import { ChevronRight, Maximize, Minus, Plus, X } from "lucide-react";
import { bitRate, capacityLabel, buildTopology, linkTraffic, localRates } from "./topology.js";

function routeName(link) {
  if (link.direct && link.circuit) return "Direct + circuit";
  return link.direct ? "Direct" : "Circuit";
}

function LinkRates({ traffic, title }) {
  const { x, y, rates } = traffic;
  return <g className="link-rates" transform={`translate(${x} ${y})`}>
    <title>{title}</title>
    <rect x="-46" y="-17" width="92" height="34" rx="5" />
    <text y="-3" textAnchor="middle">↓ {bitRate(rates.rx)}</text>
    <text y="11" textAnchor="middle">↑ {bitRate(rates.tx)}</text>
  </g>;
}

function linkTitle(link, rates) {
  const trees = ["Tree 1", "Tree 2"].filter((_, i) => link.lanes & (1 << i));
  return [routeName(link), ...trees, link.rtt_ms != null && link.rtt_ms + " ms RTT",
    rates && "↓" + bitRate(rates.rx) + " ↑" + bitRate(rates.tx),
    rates && "Audio ↓" + bitRate(rates.audio_rx) + " ↑" + bitRate(rates.audio_tx),
    link.degraded && "Degraded"].filter(Boolean).join(" · ");
}

function RateCells({ rates }) {
  return <>{["rx", "tx", "audio_rx", "audio_tx"].map(key =>
    <td key={key} className={rates[key] === 0 ? "idle" : ""}>{bitRate(rates[key])}</td>)}</>;
}

function TrafficTable({ rows, label, relays = false }) {
  if (!rows.length) return null;
  return <div className="traffic-scroll">
    <table className="traffic-table">
      <caption>{label}</caption>
      <thead><tr><th>{relays ? "Relay" : "Route"}</th>
        <th>Down ↓</th><th>Up ↑</th><th>Audio ↓</th><th>Audio ↑</th>
        {relays ? <><th>RTT</th><th>Circuits</th><th>Status</th><th>Relay capacity</th></> :
          <th title="Per connection, verified foreground audio over three seconds">Useful ↓ · RTT · Queued</th>}
      </tr></thead>
      <tbody>{rows.map(row => <tr key={row.peer + "/" + (row.relay ?? "")}>
        <th scope="row">{relays ? <><span title={row.endpoint}>{row.endpoint}</span>
          <small>{row.reference}</small></> : row.label}</th>
        <RateCells rates={row.rates} />
        {relays && <><td>{row.rtt_ms == null ? "—" : row.rtt_ms + " ms"}</td><td>{row.circuits}</td>
          <td data-status={row.status}>{row.status}</td><td title={row.capacity ? "Forwarding " + bitRate(row.capacity.used_bps) : undefined}>{capacityLabel(row.capacity)}</td></>}
        {!relays && <td>{row.paths?.map(p =>
          <div key={p.connection} title={`Connection ${p.connection} · Busy rate ${bitRate(p.verified_bps)} · Send ${p.flush_ms ?? "—"} ms · ${p.failures} failures`}>
            {bitRate(p.foreground_bps)} · {p.rtt_ms ?? "—"} ms · {Math.ceil(p.queued_bytes / 1024)} KiB
          </div>)}</td>}
      </tr>)}</tbody>
    </table>
  </div>;
}

function zoomAt(frame, factor, dx = 0, dy = 0) {
  const scale = Math.max(Math.min(frame.scale, 0.04), Math.min(4, frame.scale * factor));
  const shift = 1 / frame.scale - 1 / scale;
  return { x: frame.x + dx * shift, y: frame.y + dy * shift, scale };
}

export default function TopologyDialog({ room, displayName, onClose }) {
  const dialog = useRef(null);
  const stage = useRef(null);
  const drag = useRef(null);
  const [size, setSize] = useState({ width: 720, height: 320 });
  const [camera, setCamera] = useState(null);
  const [selection, setSelection] = useState(room.localPeerId);
  const [lane, setLane] = useState(0);
  const { topology, peers, localPeerId, active, networkMetrics: metrics } = room;
  const graph = useMemo(() => buildTopology(topology, peers, localPeerId, active),
    [topology, peers, localPeerId, active]);
  const selected = graph.nodes.get(selection) ?? graph.nodes.get(localPeerId);
  const neighbors = graph.adjacency.get(selected.id);
  const stats = selected.peer;
  const received = metrics?.received_bytes[selected.id];
  const traffic = room.localTraffic;
  const rates = useMemo(() => localRates(traffic), [traffic]);
  const relays = traffic?.relays ?? [];
  const relayName = id => relays.find(r => r.peer === id)?.reference ?? id.slice(-8);
  const routes = (traffic?.peers ?? []).filter(row => selected.infrastructure
    ? row.relay === selected.id : selected.id === localPeerId || row.peer === selected.id)
    .map(row => ({...row, label: selected.infrastructure ? displayName(row.peer)
      : (selected.id === localPeerId ? displayName(row.peer) + " · " : "") +
        (row.relay ? "Via " + relayName(row.relay) : "Direct")}));
  const fitted = useMemo(() => ({
    x: graph.width / 2, y: graph.height / 2,
    scale: Math.min(1.35, (size.width - 22) / graph.width, (size.height - 30) / graph.height),
  }), [graph.width, graph.height, size]);
  const frame = camera ?? fitted;
  const viewWidth = size.width / frame.scale;
  const viewHeight = size.height / frame.scale;
  const name = id => id === localPeerId ? "You" : graph.nodes.get(id)?.infrastructure
    ? "Relay " + relayName(id).slice(0, 6) : displayName(id);
  const links = graph.links.filter(link => !lane || (link.lanes & lane)).map(link => {
    const live = linkTraffic(link, graph.nodes, localPeerId, rates);
    const title = `${name(link.source)} ↔ ${name(link.target)} · ${linkTitle(link, live?.rates)}`;
    return { link, live, title };
  });

  useEffect(() => {
    const element = dialog.current;
    element.showModal();
    const observer = new ResizeObserver(([entry]) => {
      const { width, height } = entry.contentRect;
      if (width && height) setSize({ width, height });
    });
    observer.observe(stage.current);
    return () => { observer.disconnect(); element.close(); };
  }, []);

  useEffect(() => {
    const svg = stage.current.querySelector("svg");
    function wheel(event) {
      event.preventDefault();
      if (!event.deltaY || drag.current) return;
      const rect = svg.getBoundingClientRect();
      const unit = event.deltaMode === 1 ? 16 : event.deltaMode === 2 ? rect.height : 1;
      const factor = Math.exp(-Math.max(-400, Math.min(400, event.deltaY * unit)) * 0.002);
      const dx = event.clientX - rect.left - rect.width / 2;
      const dy = event.clientY - rect.top - rect.height / 2;
      setCamera(current => zoomAt(current ?? fitted, factor, dx, dy));
    }
    svg.addEventListener("wheel", wheel, { passive: false });
    return () => svg.removeEventListener("wheel", wheel);
  }, [fitted]);

  function inspect(id, center = false) {
    setSelection(id);
    if (center) {
      const { x, y } = graph.nodes.get(id);
      setCamera({ x, y, scale: Math.max(frame.scale, 1) });
    }
  }

  function zoom(factor) {
    setCamera(current => zoomAt(current ?? fitted, factor));
  }

  return (
    <dialog className="modal-card topology-dialog" ref={dialog}
      aria-labelledby="topology-heading" onCancel={event => { event.preventDefault(); onClose(); }}
      onClick={event => {
        if (event.target !== dialog.current) return;
        const r = dialog.current.getBoundingClientRect();
        if (event.clientX < r.left || event.clientX > r.right || event.clientY < r.top || event.clientY > r.bottom) onClose();
      }}>
      <header className="panel-head split">
        <div><h2 id="topology-heading">Network topology</h2>
          <p>{graph.nodes.size} {graph.nodes.size === 1 ? "node" : "nodes"} · {graph.links.length} {graph.links.length === 1 ? "link" : "links"}</p>
        </div>
        <button type="button" className="icon-button" aria-label="Close topology" onClick={onClose}><X size={18} /></button>
      </header>
      <div className="topology-toolbar">
        <div className="topology-tabs" role="group" aria-label="Show links">
          {["All links", "Tree 1", "Tree 2"].map((label, i) =>
            <button key={label} aria-pressed={lane === i} onClick={() => setLane(i)}>{label}</button>)}
        </div>
        <div className="topology-tools">
          <button aria-label="Zoom out" title="Zoom out" onClick={() => zoom(1 / 1.5)}><Minus size={16} /></button>
          <output className="zoom-level" aria-label="Diagram scale">{Math.round(frame.scale * 100)}%</output>
          <button aria-label="Zoom in" title="Zoom in" onClick={() => zoom(1.5)}><Plus size={16} /></button>
          <button aria-label="Fit network" title="Fit network" onClick={() => setCamera(null)}><Maximize size={16} /></button>
        </div>
      </div>
      <div className="topology-stage" ref={stage}>
        <svg role="group" aria-label="Peer connections" viewBox={[frame.x - viewWidth / 2,
          frame.y - viewHeight / 2, viewWidth, viewHeight].join(" ")}
          onPointerDown={event => {
            if (event.button !== 0 || event.target.closest("[data-node]")) return;
            event.currentTarget.setPointerCapture(event.pointerId);
            drag.current = { sx: event.clientX, sy: event.clientY, ...frame };
          }}
          onPointerMove={event => {
            const start = drag.current;
            if (start) setCamera({ scale: start.scale, x: start.x - (event.clientX - start.sx) / start.scale,
              y: start.y - (event.clientY - start.sy) / start.scale });
          }} onLostPointerCapture={() => { drag.current = null; }}>
          {links.map(({ link, title }) => {
            const a = graph.nodes.get(link.source), b = graph.nodes.get(link.target);
            const line = a.x === b.x
              ? `M ${a.x} ${a.y} Q ${a.x + 68} ${(a.y + b.y) / 2} ${b.x} ${b.y}`
              : `M ${a.x} ${a.y} L ${b.x} ${b.y}`;
            return <g key={a.id + "/" + b.id}><title>{title}</title>
              {link.direct && <path d={line} className="topology-direct" />}
              {link.circuit && <path d={line} className="topology-circuit" />}
            </g>;
          })}
          {links.map(({ link, live, title }) => live &&
            <LinkRates key={link.source + "/" + link.target} traffic={live} title={title} />)}
          {[...graph.nodes.values()].map(node => {
            const label = name(node.id);
            const isLocal = node.id === localPeerId;
            const isSelected = selected.id === node.id;
            return <g key={node.id} data-node="" className={["topology-node", isLocal && "self",
              !node.reachable && "unreachable", node.infrastructure && "infra"].filter(Boolean).join(" ")}
              transform={`translate(${node.x} ${node.y})`} role="button" aria-label={label + " · " + node.id}
              aria-pressed={isSelected} tabIndex={isSelected ? 0 : -1} onClick={() => inspect(node.id)}
              onKeyDown={event => { if (["Enter", " "].includes(event.key)) { event.preventDefault(); inspect(node.id); } }}>
              <title>{label} · {node.id}</title>
              <circle r="17" className="node-target" />
              {isSelected && <circle r="13" className="node-ring" />}
              {node.infrastructure ? <rect className="node-dot" x="-6" y="-6" width="12" height="12" rx="2" />
                : <circle className="node-dot" r={isLocal ? 7 : 6} />}
              {(graph.nodes.size < 45 || frame.scale > 0.65 || isSelected || isLocal) &&
                <text y="26" textAnchor="middle">{label.length > 18 ? label.slice(0, 15) + "…" : label}</text>}
            </g>;
          })}
        </svg>
      </div>
      <div className="topology-key"><span className="key-direct">Direct</span><span className="key-circuit">Circuit</span>
        {[...graph.nodes.values()].some(n => n.infrastructure) && <span className="key-server">Relay server</span>}
        {traffic && <span>↓ Download · ↑ Upload · 3 s average</span>}
        {lane !== 0 && <span>{links.length} reported tree links</span>}
      </div>
      {relays.length > 0 && <details className="topology-traffic">
        <summary><ChevronRight size={15} aria-hidden="true" />Relay details ({relays.length})</summary>
        <p>Each relay total includes this device’s traffic with all peers using that relay.</p>
        <TrafficTable label="Relay traffic" rows={relays} relays />
      </details>}
      <section className="topology-inspect">
        <label>Inspect peer
          <select value={selected.id} onChange={event => inspect(event.target.value, true)}>
            {[...graph.nodes.keys()].map(id => <option value={id} key={id}>{name(id)} · {id.slice(-8)}</option>)}
          </select>
        </label>
        <div><strong>{selected.infrastructure ? "Relay / rendezvous" : selected.room || (selected.directory ? "Browsing" : "Known peer")}</strong>
          <p>{neighbors.length} {neighbors.length === 1 ? "link" : "links"}{!selected.reachable && " · No confirmed path from you"}</p>
        </div>
        <code>{selected.id}</code>
        {stats && <p>Local sockets {stats.direct_connections} direct / {stats.relayed_connections} circuit · {stats.direct_address_count} direct addresses
          {!selected.infrastructure && <> · Chat {stats.chat_subscribed ? "ready" : "waiting"} · Direct attempts {stats.direct_promotion_attempts} / {stats.direct_promotion_failures} failed
            {stats.direct_promotion_in_flight && " · Attempt in progress"}{stats.direct_promotion_suspended && " · Attempts suspended"}</>}</p>}
        {stats?.direct_connections > 0 && stats?.relayed_connections > 0 && <p>The circuit stays available during handoff while the client verifies delivery over a peer path.</p>}
        {received && <p>Room payload via this peer · {received.map(bytes => bytes.toLocaleString() + " B").join(" / ")}</p>}
        <TrafficTable label={selected.infrastructure ? "Peers via this relay" : "Local peer traffic"} rows={routes} />
      </section>
      {metrics && <div className="topology-delivery">
        {room.mediaMetrics && <span>Worst audio piece p95 <b>{room.mediaMetrics.worst_receiver_p95_ms ?? '—'} ms</b></span>}
        <span>Worst receiver p95 <b>{metrics.worst_receiver_p95_ms.map(v => v == null ? "pending" : v + " ms").join(" / ")}</b></span>
        <span>Circuit payload <b>{metrics.circuit_payload_bytes.toLocaleString()} B</b></span>
        <span>Directory received <b>{metrics.directory_bytes.toLocaleString()} B</b></span>
      </div>}
    </dialog>
  );
}
