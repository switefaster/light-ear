import assert from "node:assert/strict";
import test from "node:test";
import { cacheRangeForPlayback, updatePlayback, visibleCache } from "./playback.js";

const song = { session_id: "s1", track_id: "t", duration_ms: 60_000 };
const start = { ...song, kind: "start", operation_id: "op", queue_item_id: "q" };
const cache = { ...song, status: "preparing", buffered_from_ms: 0, buffered_until_ms: 6_000 };
const send = (room, type, payload) => updatePlayback(room, { type, payload });
const range = (room) => cacheRangeForPlayback(visibleCache(room));

test("a local audio failure retains the room title until idle or the next session", () => {
  const room = send({ playback: song, playbackCache: cache }, "playback", null);
  const failed = send(room, "playback_unavailable", { ...song, title: "Room song" });
  assert.equal(failed.unavailablePlayback.title, "Room song");
  assert.equal(failed.playback, null);
  assert.equal(visibleCache(failed), null);
  assert.equal(send(failed, "playback", null).unavailablePlayback, null);
  const next = send(failed, "playback", { ...song, session_id: "s2" });
  assert.equal(next.unavailablePlayback, null);
  assert.equal(send(next, "playback_unavailable", song), next);
});

test("decoded samples show before commit and survive idle ticks and both commit orders", () => {
  let state = send({}, "playback_buffer", start);
  state = send(state, "playback_cache", cache);
  state = send(state, "playback", null);
  assert.deepEqual(range(state), { start: 0, width: 10 });
  state = send(state, "playback_cache", { ...cache, status: "ready", buffered_until_ms: 60_000 });
  for (const first of ["playback", "playback_buffer"]) {
    const other = first === "playback" ? "playback_buffer" : "playback";
    let committed = send(state, first, first === "playback" ? song : null);
    committed = send(committed, other, other === "playback" ? song : null);
    assert.equal(committed.reservedItem, "q");
    assert.deepEqual(range(committed), { start: 0, width: 100 });
    assert.equal(range(send(committed, "playback", null)), null);
  }
});

test("replays and late events cannot reuse the previous track window", () => {
  const initial = { playback: song, playbackCache: cache };
  for (const next of [{ ...song, session_id: "s2" }, { ...song, track_id: "t2" }]) {
    let state = send(initial, "playback", next);
    assert.equal(range(state), null);
    state = send(state, "playback_cache", { ...cache, ...next });
    assert.equal(send(state, "playback_cache", cache), state);
  }
});

test("a new seek clears the previous range and progress updates preserve the new one", () => {
  const seek = { ...start, operation_id: "seek", kind: "seek" };
  let state = send({ playback: song, playbackCache: cache }, "playback_buffer", seek);
  assert.equal(range(state), null);
  state = send(state, "playback_cache", { ...cache, buffered_from_ms: 45_000, buffered_until_ms: 60_100 });
  state = send(state, "playback_buffer", { ...seek, ready: 2 });
  assert.deepEqual(range(state), { start: 75, width: 25 });
  assert.equal(range(send(state, "playback_cache", { ...cache, status: "failed" })), null);
});
