function matches(cache, target) {
  return Boolean(cache && target && cache.session_id === target.session_id && cache.track_id === target.track_id);
}

export function visibleCache({ playbackBuffer, playback, playbackCache }) {
  return matches(playbackCache, playbackBuffer ?? playback) ? playbackCache : null;
}

export function updatePlayback(room, { type, payload }) {
  switch (type) {
    case "playback": {
      const next = { ...room, playback: payload, unavailablePlayback: null };
      return { ...next, playbackCache: visibleCache(next) };
    }
    case "playback_unavailable":
      if (room.playback && !matches(payload, room.playback)) return room;
      return { ...room, playback: null, playbackCache: null, unavailablePlayback: payload };
    case "playback_buffer": {
      // Clearing preparation and committing playback arrive as separate events.
      // Preserve the decoded window across that gap, including a complete short song.
      const newSeek = payload?.kind === "seek" && payload.operation_id !== room.playbackBuffer?.operation_id;
      return {
        ...room,
        playbackBuffer: payload,
        reservedItem: payload?.queue_item_id ?? room.reservedItem,
        playbackCache: newSeek || (payload && !matches(room.playbackCache, payload)) ? null : room.playbackCache,
      };
    }
    case "playback_cache": {
      const target = room.playbackBuffer ?? room.playback;
      if (payload && target && !matches(payload, target)) return room;
      return { ...room, playbackCache: payload };
    }
    default:
      return room;
  }
}

export function cacheRangeForPlayback(cache) {
  if (!cache || cache.status === "failed" || !(cache.duration_ms > 0)) return null;
  const percent = (ms) => Math.min(100, Math.max(0, (ms / cache.duration_ms) * 100));
  const start = percent(cache.buffered_from_ms ?? 0);
  const end = percent(cache.buffered_until_ms);
  return end > start ? { start, width: end - start } : null;
}
