import React, { createContext, useCallback, useContext, useEffect, useRef, useState } from "react";
import { AudioLines, Mic, MicOff, RefreshCw, SlidersHorizontal, Volume2, VolumeX, X } from "lucide-react";
import { canHoldToTalk, namedSpeakers, voicePreferences } from "./voice.js";
import "./voice.css";

const Voice = createContext(null);
const initial = { mode: "off", level: 0, speakers: [] };
const preferenceKey = "voiceSettings";

export function VoiceProvider({ invoke, room, showAudio, children }) {
  const [settings, setSettings] = useState(() => voicePreferences(localStorage.getItem(preferenceKey)));
  const [view, setView] = useState(initial);
  const [failure, setFailure] = useState("");
  const version = useRef(0);
  const commands = useRef(Promise.resolve());
  const control = useCallback(action => {
    const serial = ++version.current;
    // Preserve press/release order even if the WebView delivers promises out of order.
    commands.current = commands.current.then(() => invoke("voice_control", { action }))
      .then(next => {
        if (serial === version.current) {
          setFailure("");
          if (next) setView(next);
        }
      }).catch(e => { if (serial === version.current) setFailure(String(e)); });
  }, [invoke]);
  const configure = useCallback((next, output) => {
    control({ type: "configure", settings: { ...next, output: output || null } });
  }, [control]);
  useEffect(() => {
    configure(settings, localStorage.getItem("audioOutputDevice"));
  }, [configure, settings]);
  function change(patch) {
    const next = { ...settings, ...patch };
    setSettings(next);
    try { localStorage.setItem(preferenceKey, JSON.stringify(next)); }
    catch { setFailure("Unable to save voice preferences on this device."); }
  }
  useEffect(() => {
    if (!room && !showAudio) return;
    let canceled = false, timer;
    async function poll() {
      const serial = version.current;
      try {
        const next = await invoke("voice_status");
        if (!canceled && next && version.current === serial) {
          setView(old => JSON.stringify(old) === JSON.stringify(next) ? old : next);
        }
      } catch { if (!canceled) setFailure("Voice controls unavailable."); }
      if (!canceled) timer = setTimeout(poll, showAudio ? 80 : 150);
    }
    poll();
    return () => { canceled = true; clearTimeout(timer); };
  }, [invoke, room, showAudio]);
  useEffect(() => {
    const stop = () => control({ type: "stop" });
    window.addEventListener("pagehide", stop);
    return () => { window.removeEventListener("pagehide", stop); };
  }, [control]);
  const testing = ["recording", "playback"].includes(view.mode);
  return <Voice.Provider value={{ settings, change, control, configure, view, testing, room, error: failure || view.error }}>
    {children}
  </Voice.Provider>;
}

function Slider({ label, value, max = 100, onChange, disabled }) {
  return <label className="voice-slider">
    <span title={label}>{label}</span>
    <input type="range" min="0" max={max} value={value} aria-label={label} disabled={disabled}
      onChange={event => onChange(Number(event.target.value))} />
    <output>{value}%</output>
  </label>;
}

export function VoiceInput({ invoke, output, outputBusy, outputMissing }) {
  const { settings, change, control, configure, view, testing, error } = useContext(Voice);
  const [devices, setDevices] = useState([]);
  const [refresh, setRefresh] = useState(0);
  const [loading, setLoading] = useState(true);
  const [problem, setProblem] = useState("");
  useEffect(() => {
    let active = true;
    setLoading(true);
    setProblem("");
    invoke("list_input_devices").then(list => { if (active) setDevices(list || []); })
      .catch(e => { if (active) setProblem(String(e)); })
      .finally(() => { if (active) setLoading(false); });
    return () => { active = false; };
  }, [refresh, invoke]);
  useEffect(() => () => control({ type: "cancel_test" }), [control, output]);
  const missing = settings.device && !loading && !devices.some(d => d.id === settings.device);
  const system = devices.find(d => d.is_default);
  const live = view.mode === "live";
  const test = () => {
    if (testing) return control({ type: "stop" });
    configure(settings, output);
    control({ type: "test" });
  };
  const hint = view.mode === "recording" ? "Recording a 3-second clip privately…"
    : view.mode === "playback" ? "Playing your voice back on this device…"
    : missing ? "Reconnect this microphone or choose another input."
    : live ? "Testing mutes your room mic. Turn it back on when you’re ready."
    : "Test records 3 seconds, plays it back privately, then discards it.";
  return <>
    <label className="field" htmlFor="voice-input">Microphone</label>
    <div className="settings-control-row">
      <select id="voice-input" value={settings.device || ""} disabled={loading || testing}
        onChange={e => change({ device: e.target.value || null })}>
        <option value="">System default{system ? " · " + system.name : ""}</option>
        {missing && <option value={settings.device}>Saved microphone (disconnected)</option>}
        {devices.map(d => <option key={d.id} value={d.id}>{d.name}</option>)}
      </select>
      <button className="icon-button" type="button" title="Refresh microphones" aria-label="Refresh microphones"
        onClick={() => setRefresh(n => n + 1)} disabled={loading || testing}><RefreshCw size={16}/></button>
      <button type="button" className="btn subtle test-sound" disabled={!testing && (loading || missing || outputBusy || outputMissing)}
        onClick={test}><Mic size={16}/>{testing ? "Stop test" : live ? "Mute & test" : "Test mic"}</button>
    </div>
    <div className="voice-meter" role="meter" aria-label="Microphone level" aria-valuenow={view.level}
      aria-valuemin="0" aria-valuemax="100"><span style={{ width: view.level + "%" }}/></div>
    <p className="setting-note" aria-live="polite">{hint}</p>
    {(error || problem) && <p className="setting-error" role="alert">{error || problem}</p>}
    <div className="voice-mode">
      <label htmlFor="voice-mode">Room microphone</label>
      {live && <button type="button" className="btn subtle" onClick={() => control({type:"stop"})}>Mute my mic</button>}
      <div className="settings-control-row"><select id="voice-mode" disabled={testing} value={settings.push ? "hold" : "toggle"}
        onChange={e => change({ push: e.target.value === "hold" })}>
        <option value="toggle">Click to toggle</option>
        <option value="hold">Push-to-talk · hold V</option>
      </select></div>
    </div>
    <p className="setting-note">{settings.push ? "Hold the mic button or V while light-ear is focused. Typing keeps V available for text." :
      "Your mic starts off in every room. Click it to speak to everyone in the room."}</p>
    <div className="voice-options">
      <label><input type="checkbox" checked={settings.echo} onChange={e => change({echo:e.target.checked})}/> Echo cancellation</label>
      <label><input type="checkbox" checked={settings.reverb} onChange={e => change({reverb:e.target.checked})}/> Reverb on my voice</label>
    </div>
    <h4>Listening</h4>
    <Slider label="Voice volume" value={settings.volume} onChange={volume => change({volume})}/>
    <label className="voice-check"><input type="checkbox" checked={settings.duck} onChange={e => change({duck:e.target.checked})}/>
      Lower music when anyone speaks</label>
    <Slider label="Reduce music by" value={settings.reduction} disabled={!settings.duck} onChange={reduction => change({reduction})}/>
  </>;
}

function VoiceMixer({ displayName, close, openSettings }) {
  const { view, settings, change, control } = useContext(Voice);
  const ref = useRef(null);
  useEffect(() => {
    const node = ref.current;
    node.showModal();
    return () => node.close();
  }, []);
  const speakers = namedSpeakers(view.speakers, displayName);
  return <dialog ref={ref} className="voice-mixer" aria-labelledby="voice-title" onCancel={close}
    onClick={e => { if (e.target === ref.current) close(); }}>
    <div>
      <header className="drawer-head"><div className="drawer-title"><AudioLines size={21}/><h2 id="voice-title">Voice mixer</h2></div>
        <button className="icon-button" aria-label="Close mixer" onClick={close}><X size={17}/></button>
      </header>
      <section className="voice-mixer-body">
        <Slider label="All voices" value={settings.volume} onChange={volume => change({volume})}/>
        <p className="setting-note">These controls change what you hear on this device.</p>
        {!speakers.length && <p className="voice-empty">Other listeners will appear here when they join.</p>}
        {speakers.map(s => {
          const update = patch => control({type:"speaker", peer:s.peer, volume:s.volume, muted:s.muted, ...patch});
          return <div className="voice-person" key={s.peer}>
            <div>
              <Slider label={s.label} max={150} value={s.volume} disabled={s.muted} onChange={volume => update({volume})}/>
              <small className={s.talking ? "is-speaking" : ""}>{!s.ready ? "Waiting for a compatible voice route" : s.muted ? "Muted" : s.talking ? "Speaking" : "Connected"}</small>
            </div>
            <button type="button" className="icon-button" aria-pressed={s.muted}
              aria-label={(s.muted ? "Unmute " : "Mute ") + s.label} onClick={() => update({muted:!s.muted})}>
              {s.muted ? <VolumeX size={17}/> : <Volume2 size={17}/>}
            </button>
          </div>;
        })}
        <footer><button type="button" className="btn subtle" onClick={() => {close();openSettings();}}>Audio settings</button>
          {view.mode === "live" && <button type="button" className="btn" onClick={() => control({type:"stop"})}>Mute my mic</button>}</footer>
      </section>
    </div>
  </dialog>;
}

export function RoomVoice({ displayName, openSettings }) {
  const { control, settings, view, room, testing, error } = useContext(Voice);
  const [open, setOpen] = useState(false);
  const held = useRef("");
  const live = view.mode === "live";
  const push = settings.push;
  const release = useCallback(source => {
    if (held.current && (!source || source === held.current)) {
      held.current = "";
      control({type:"stop"});
    }
  }, [control]);
  const hold = useCallback(source => {
    if (held.current || !push || testing) return;
    held.current = source;
    control({type:"activate", room, push:true});
  }, [room, control, push, testing]);
  useEffect(() => {
    if (!push) return;
    const down = e => {
      if (canHoldToTalk(e, !!document.querySelector('dialog[open],[role="dialog"]'))) {
        e.preventDefault();
        hold("key");
      }
    };
    const up = e => { if (e.code === "KeyV") release("key"); };
    const cancel = () => release();
    document.addEventListener("keydown", down);
    window.addEventListener("keyup", up, true);
    window.addEventListener("blur", cancel);
    document.addEventListener("visibilitychange", cancel);
    return () => {
      cancel();
      document.removeEventListener("keydown", down);
      window.removeEventListener("keyup", up, true);
      window.removeEventListener("blur", cancel);
      document.removeEventListener("visibilitychange", cancel);
    };
  }, [push, hold, release]);
  const speaking = namedSpeakers(view.speakers, displayName).filter(p => p.talking && !p.muted).map(p => p.label);
  const hint = push ? "Hold V or this button to speak" : live ? "Mute microphone" : "Turn on microphone";
  return <div className="voice-toolbar">
    {error && <button type="button" className="voice-warning" onClick={openSettings} title={error}>Check mic</button>}
    <button type="button" className={"voice-mic" + (live ? " live" : "") + (view.talking ? " talking" : "")}
      disabled={testing} title={hint} aria-label={hint} aria-pressed={live}
      onClick={() => { if (!push) control(live ? {type:"stop"} : {type:"activate",room,push:false}); }}
      onPointerDown={e => {
        if (push && e.button === 0) { e.currentTarget.setPointerCapture(e.pointerId); hold("pointer"); }
      }}
      onPointerUp={() => release("pointer")} onPointerCancel={() => release("pointer")}
      onLostPointerCapture={() => release("pointer")}
      onKeyDown={e => { if (push && ["Space","Enter"].includes(e.code) && !e.repeat) hold("button"); }}
      onKeyUp={() => release("button")} onBlur={() => release("button")}>
      {live ? <Mic size={16}/> : <MicOff size={16}/>}
      <span>{testing ? "Testing" : live ? "Mic live" : push ? "Hold V" : "Mic off"}</span>
    </button>
    <button type="button" className="voice-open" aria-label="Voice mixer" title={speaking.join(", ") || "Voice mixer"}
      aria-haspopup="dialog" onClick={() => setOpen(true)}>
      {speaking.length ? <><AudioLines size={16}/><span>{speaking.join(", ")}</span></> : <SlidersHorizontal size={16}/>}
    </button>
    {open && <VoiceMixer close={() => setOpen(false)} displayName={displayName} openSettings={openSettings}/>}
  </div>;
}
