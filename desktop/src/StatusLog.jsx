import React, { useEffect, useLayoutEffect, useMemo, useRef, useState } from "react";
import { Download, FolderOpen, Search } from "lucide-react";

const categories = ["system", "update", "network", "sync", "queue", "vote", "playback", "media", "output"];
const pageSize = 150;
const time = new Intl.DateTimeFormat(undefined, { hour: "2-digit", minute: "2-digit", second: "2-digit" });

export default function StatusLog({ invoke, listen }) {
  const [records, setRecords] = useState([]);
  const [diagnostics, setDiagnostics] = useState(false);
  const [query, setQuery] = useState("");
  const [level, setLevel] = useState("");
  const [category, setCategory] = useState("");
  const [first, setFirst] = useState(null);
  const [feedback, setFeedback] = useState("");
  const [busy, setBusy] = useState(false);
  const list = useRef(null);
  const follow = useRef(true);
  const previousHeight = useRef(null);

  useEffect(() => {
    let active = true;
    let unsubscribe;
    async function load() {
      // Subscribe first. A record may arrive while the disk snapshot is in flight.
      unsubscribe = await listen("desktop-log", ({payload}) => {
        if (active) setRecords(current => current.at(-1)?.sequence >= payload.sequence
          ? current : [...current, payload]);
      });
      if (!active) { unsubscribe(); return; }
      const snapshot = await invoke("launch_logs");
      if (active) setRecords(current => {
        const merged = new Map([...snapshot, ...current].map(r => [r.sequence, r]));
        return [...merged.values()].sort((a,b) => a.sequence - b.sequence);
      });
    }
    load().catch(() => { if (active) setFeedback("Could not load this launch’s saved entries."); });
    return () => { active = false; unsubscribe?.(); };
  }, [invoke, listen]);

  const filtered = useMemo(() => {
    const needle = query.trim().toLowerCase();
    return records.filter(r => (diagnostics || !r.diagnostic) && (!level || r.level === level)
      && (!category || r.category === category)
      && (!needle || [r.message, r.code, r.level, diagnostics && JSON.stringify(r.details)].join(" ").toLowerCase().includes(needle)));
  }, [records, diagnostics, query, level, category]);

  const firstVisible = first ?? filtered.at(-pageSize)?.sequence ?? filtered[0]?.sequence;
  const visible = filtered.filter(r => r.sequence >= firstVisible);
  const hasEarlier = filtered[0]?.sequence < firstVisible;
  useLayoutEffect(() => {
    const el = list.current;
    if (previousHeight.current !== null) {
      el.scrollTop += el.scrollHeight - previousHeight.current;
      previousHeight.current = null;
    } else if (follow.current) el.scrollTop = el.scrollHeight;
  }, [records, first, query, level, category, diagnostics]);

  function resetFilter(setter, value) {
    follow.current = true;
    setFirst(null);
    setter(value);
  }
  async function fileAction(command) {
    setBusy(true);
    setFeedback("");
    try {
      const result = await invoke(command);
      if (command === "export_status_logs" && result) setFeedback("This launch was exported.");
    } catch (err) { setFeedback(String(err)); }
    finally { setBusy(false); }
  }
  return <div className="settings-log">
    <div className="log-toolbar">
      <label className="log-search"><Search size={15} aria-hidden="true" />
        <input type="search" aria-label="Search status log" placeholder="Search this launch" value={query}
          onChange={e => resetFilter(setQuery, e.target.value)} /></label>
      <select aria-label="Severity" value={level} onChange={e => resetFilter(setLevel, e.target.value)}>
        <option value="">All severities</option><option value="info">Info</option><option value="warn">Warning</option><option value="error">Error</option>
      </select>
      <select aria-label="Category" value={category} onChange={e => resetFilter(setCategory, e.target.value)}>
        <option value="">All categories</option>{categories.map(c => <option key={c} value={c}>{c}</option>)}
      </select>
    </div>
    <label className="log-diagnostic-toggle"><input type="checkbox" checked={diagnostics} onChange={e => resetFilter(setDiagnostics,e.target.checked)} /> Show diagnostics</label>
    <div className="log-list" role="log" aria-label="This launch" aria-live="off" ref={list} onScroll={e => {
      const el = e.currentTarget;
      follow.current = el.scrollHeight - el.clientHeight - el.scrollTop < 32;
      if (!follow.current && first === null) setFirst(firstVisible);
    }}>
      {hasEarlier && <button type="button" className="btn subtle" onClick={() => {
        previousHeight.current = list.current.scrollHeight;
        follow.current = false;
        const earlier = filtered.filter(r => r.sequence < firstVisible);
        setFirst(earlier.at(-pageSize)?.sequence ?? earlier[0].sequence);
      }}>Show earlier entries</button>}
      {!visible.length && <div className="empty-state">No entries match this view.</div>}
      {visible.map(r => <article className={`log-entry log-${r.level}`} key={r.sequence}>
        <div className="log-entry-meta"><time dateTime={r.at} title={r.at}>{time.format(new Date(r.at))}</time>
          <strong>{r.level === "warn" ? "warning" : r.level}</strong><span>{r.category}</span>{r.details?.peer && <span>Peer {r.details.peer}</span>}</div>
        <p>{r.message}{r.details?.cause && ` ${r.details.cause}.`}</p>
        {diagnostics && <div className="log-details"><code>{r.code}</code>{Object.entries(r.details ?? {}).filter(([k]) => k !== "cause" && k !== "peer").map(([k,v]) =>
          <span key={k}>{k.replaceAll("_"," ")} · {String(v)}</span>)}</div>}
      </article>)}
    </div>
    <div className="log-file-actions">
      <button type="button" className="btn subtle" disabled={busy} onClick={() => fileAction("open_log_folder")}><FolderOpen size={15}/> Open log folder</button>
      <button type="button" className="btn subtle" disabled={busy} onClick={() => fileAction("export_status_logs")}><Download size={15}/> Export this launch</button>
    </div>
    {feedback && <p role="status" className="setting-note">{feedback}</p>}
  </div>;
}
