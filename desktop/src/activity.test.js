import { test } from "node:test";
import assert from "node:assert/strict";
import { addNotice, roomActivity, updateMembership, updateNames, updateQueue, updateVote } from "./activity.js";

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

test("a proposal produces one notice even if the modal closes or a ballot updates it", () => {
  const vote = { vote_id: "v1", proposer: "sam", action_label: "skip current track" };
  let state = updateVote(room(), event(vote));
  state = updateVote(state, event({ ...vote, approvals: 2 }));
  state = updateVote(state, event(null));
  state = updateVote(state, event(vote));
  assert.equal(state.notices.length, 1);
  assert.equal(state.notices[0].text, "opened a vote to skip current track.");
  assert.equal(state.notices[0].actor, "sam");
  state = updateVote(state, event({ ...vote, vote_id: "v2" }));
  assert.equal(state.notices.length, 2);
});

test("notices are bounded, local to the active room, and independent of history", () => {
  let state = room();
  for (let id = 0; id < 80; id++) state = addNotice(state, { id, kind: "vote" });
  assert.equal(state.notices.length, 60);
  assert.equal(state.notices[0].id, 20);
  assert.deepEqual(state.messages, []);
  state = { ...state, ...roomActivity(), active: null };
  assert.deepEqual(updateVote(state, event({ vote_id: "other" })).notices, []);
});
