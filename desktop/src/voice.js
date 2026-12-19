export const voiceDefaults = Object.freeze({
  device: null, push: false, duck: false, reduction: 25, echo: false, reverb: false, volume: 100,
});

export function voicePreferences(raw) {
  let stored;
  try { stored = JSON.parse(raw); } catch { return { ...voiceDefaults }; }
  const prefs = { ...voiceDefaults };
  if (typeof stored?.device === "string" && stored.device) prefs.device = stored.device;
  for (const key of ["push", "duck", "echo", "reverb"]) prefs[key] = stored?.[key] === true;
  for (const key of ["volume", "reduction"]) {
    if (Number.isInteger(stored?.[key])) prefs[key] = Math.min(100, Math.max(0, stored[key]));
  }
  return prefs;
}

export function canHoldToTalk(event, modal) {
  return event.code === "KeyV" && !modal && !event.repeat && !event.defaultPrevented &&
    !event.isComposing && event.keyCode !== 229 && !event.ctrlKey && !event.altKey &&
    !event.metaKey && !event.shiftKey && !event.target?.isContentEditable &&
    !["INPUT", "TEXTAREA", "SELECT"].includes(event.target?.tagName);
}

export function namedSpeakers(speakers, displayName) {
  const names = speakers.map(s => displayName(s.peer));
  return speakers.map((speaker, i) => ({
    ...speaker,
    label: names.lastIndexOf(names[i]) === names.indexOf(names[i])
      ? names[i] : names[i] + " · " + speaker.peer.slice(-6),
  }));
}
