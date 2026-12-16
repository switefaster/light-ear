// Only this device's current room timeline contains notices. Chat history stays causal.
export function roomActivity(joinedAt = 0) {
  return { notices: [], joinedAt, reservedItem: null, memberNames: new Map() };
}

export function addNotice(room, notice) {
  if (!room.active) return room;
  const earlier = room.notices.filter(item => item.id !== notice.id);
  return { ...room, notices: [...earlier, { ...notice, system: true }].slice(-60) };
}

export function updateNames(room, claims) {
  // A socket can close before the signed membership expires. Remember the alias
  // for the leave notice even if the live name claim has already disappeared.
  const names = new Map(claims.map(peer => [peer.peer_id, peer.name]));
  const members = room.topology?.rooms_by_peer ?? {};
  for (const [id, name] of room.memberNames) {
    if (!names.has(id) && room.active && members[id] === room.active) names.set(id, name);
  }
  const notices = room.notices.map(item =>
    item.actor && !item.name && names.has(item.actor) ? { ...item, name: names.get(item.actor) } : item);
  return { ...room, peerNames: claims, memberNames: names, notices };
}

export function updateMembership(room, event) {
  const previous = room.topology?.rooms_by_peer;
  const next = event.payload?.rooms_by_peer;
  let result = { ...room, topology: event.payload };
  // Topology arrives before the room switch. Establish the roster silently and
  // ignore transport changes, browsers and membership in other rooms.
  if (!room.active || previous?.[room.localPeerId] !== room.active ||
      next?.[room.localPeerId] !== room.active) return result;
  for (const actor of new Set([...Object.keys(previous), ...Object.keys(next)])) {
    const joined = next[actor] === room.active;
    if ((previous[actor] === room.active) === joined) continue;
    result = addNotice(result, {
      id: `member-${event.id}-${actor}`, sent_at: event.at, actor, name: room.memberNames.get(actor),
      kind: joined ? "join" : "leave", text: joined ? "joined the room." : "left the room.",
    });
  }
  return result;
}

export function updateQueue(room, event) {
  const queue = event.payload;
  const before = room.queue?.items ?? [];
  const after = queue?.items ?? [];
  const reservedItem = after.some(item => item.item_id === room.reservedItem) ? room.reservedItem : null;
  const result = { ...room, queue, reservedItem };
  // A queue snapshot can also be initial sync, a refresh, or a reorder.
  if (!room.active || queue?.version !== (room.queue?.version ?? 0) + 1) return result;
  const added = after.length === before.length + 1;
  const shorter = added ? before : after;
  const longer = added ? after : before;
  if (longer.length !== shorter.length + 1) return result;
  const index = added ? before.length : before.findIndex((item, i) => item.item_id !== after[i]?.item_id);
  if (index < 0 || shorter.some((item, i) => item.item_id !== longer[i < index ? i : i+1].item_id)) {
    return result;
  }
  const item = longer[index];
  // Starts and failed preparations both consume the reserved item. The buffer
  // view can clear before the queue update arrives.
  if (!added && item.item_id === room.reservedItem) return result;
  if (added && !room.queue?.version && item.added_at_micros < room.joinedAt) return result;
  const actor = added ? item.requested_by : null;
  const title = item.track.title;
  return addNotice(result, {
    id: `queue-${queue.version}-${item.item_id}`, sent_at: event.at,
    kind: added ? "add" : "remove", actor, name: room.memberNames.get(actor),
    text: added ? `added “${title}” to the queue.` : `“${title}” was removed from the queue.`,
  });
}

const playbackFailures = new Set([
  "playback.prepare_abandoned", "playback.remote_cancel", "playback.leader_expired",
  "playback.listener_failed", "playback.leader_failed", "playback.sync_failed",
]);

export function showFeedback(current, { payload, id, at }) {
  const { code, message, details, level } = payload;
  const text = details?.cause ? `${message} ${details.cause}.` : message;
  if (playbackFailures.has(code) && current.active) {
    const key = `playback-${details?.session || details?.operation || id}`;
    return addNotice(current, { id: key, sent_at: at, kind: "playback", text });
  }
  if (code === "playback.skipped") {
    return addNotice(current, { id: `skip-${details?.vote || id}`, sent_at: at, kind: "skip", text });
  }
  const success = code === "queue.added";
  if (success || code.startsWith("queue.") || code.endsWith("command_failed")
      || ["vote.submit_failed", "playback.idle", "network.room_change_failed",
          "network.chat_no_route", "network.chat_congested", "output.selection_failed"].includes(code)
      || (level === "error" && code !== "playback.stream_failed")) {
    return { ...current, toasts: [...current.toasts, { id, text, success }].slice(-3) };
  }
  return current;
}
