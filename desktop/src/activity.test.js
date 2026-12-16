import { test } from "node:test";
import assert from "node:assert/strict";
import { addNotice, roomActivity, showFeedback, updateMembership, updateNames, updateQueue } from "./activity.js";

const room = () => ({ ...roomActivity(100), active: "music", localPeerId: "me", messages: [] });
const event = (payload, at = 200) => ({ payload, at, id: String(at) });
const topology = (others, at) => event({ rooms_by_peer: { me: "music", ...others } }, at);
const item = (id, at = 150) => ({
  item_id: id, requested_by: "sam", added_at_micros: at, track: { title: "A & B / Encore?" },
});
const queue = (version, ...items) => event({ version, items });

test("signed roster changes produce one join and leave, independent of sockets and aliases", () => {
  let state = updateMembership(room(), topology({ sam: "music", other: null }));
  state = updateMembership(state, topology({ sam: "music", other: "elsewhere" }));
  assert.deepEqual(state.notices, []);
  state = updateMembership(state, topology({ sam: "music", other: "music" }, 205));
  state = updateNames(state, [{ peer_id: "sam", name: "Alex" }, { peer_id: "other", name: "Alex" }]);
  state = updateNames(state, []);
  state = updateMembership(state, topology({ sam: "music", other: "music" }, 206));
  state = updateMembership(state, topology({ sam: "music" }, 207));
  assert.deepEqual(state.notices.map(n => [n.kind, n.actor, n.name]), [
    ["join", "other", "Alex"], ["leave", "other", "Alex"],
  ]);
  state = updateMembership(state, event({ rooms_by_peer: { me: null } }));
  assert.equal(state.notices.length, 2);
  assert.deepEqual(state.messages, []);
});

test("queue edits use item IDs and retain titles while refreshes, moves and catch-up stay quiet", () => {
  const first = item("first", 50), second = item("second");
  let state = updateQueue(room(), queue(1, first));
  assert.equal(state.notices.length, 0);
  state = updateQueue(state, queue(2, first, second));
  state = updateQueue(state, queue(2, first, second));
  state = updateQueue(state, queue(3, second, first));
  state = updateQueue(state, queue(4, second));
  state = updateQueue(state, queue(9, second, item("earlier")));
  assert.deepEqual(state.notices.map(n => n.kind), ["add", "remove"]);
  assert.equal(state.notices[0].actor, "sam");
  assert.ok(state.notices.every(n => n.text.includes("A & B / Encore?")));
});

test("starting or skipping a reserved song is not a manual queue removal", () => {
  let state = updateQueue(room(), queue(1, item("first")));
  state = { ...state, reservedItem: "first", playbackBuffer: null };
  state = updateQueue(state, queue(2, item("first"), item("next")));
  state = updateQueue(state, queue(3, item("next")));
  assert.equal(state.reservedItem, null);
  assert.deepEqual(state.notices.map(n => n.kind), ["add", "add"]);
});

test("only completed skips reach chat, with the skipped title even after playback advances", () => {
  let state = { ...room(), playback: { title: "Next song" }, toasts: [] };
  const details = { vote: "v1" };
  for (const code of ["vote.opened", "vote.ballot", "vote.passed", "vote.rejected", "vote.expired", "vote.invalidated"]) {
    state = showFeedback(state, event({ code, message: "Vote", details }));
  }
  assert.deepEqual(state.notices, []);
  const message = "The room skipped “A & B / Live: Encore?”.";
  const skip = { code: "playback.skipped", message, details };
  state = showFeedback(state, event(skip));
  state = showFeedback(state, event(skip, 201));
  assert.deepEqual(state.notices.map(n => [n.kind, n.text]), [["skip", message]]);
  assert.deepEqual(state.messages, []);
  assert.deepEqual(state.toasts, []);
  state = showFeedback(state, event({ ...skip, details: { vote: "v2" } }, 210));
  assert.equal(state.notices.length, 2);
});

test("notices are bounded, local to the active room, and independent of history", () => {
  let state = room();
  for (let id = 0; id < 80; id++) state = addNotice(state, { id, kind: "skip" });
  assert.equal(state.notices.length, 60);
  assert.equal(state.notices[0].id, 20);
  assert.deepEqual(state.messages, []);
  state = { ...state, ...roomActivity(), active: null };
  assert.deepEqual(showFeedback(state, event({ code: "playback.skipped", message: "Skip" })).notices, []);
});
