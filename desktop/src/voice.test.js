import test from "node:test";
import assert from "node:assert/strict";
import { voicePreferences, canHoldToTalk, namedSpeakers } from "./voice.js";

test("only local preferences survive reopening the app", () => {
  const prefs = voicePreferences('{"mode":"live","push":true,"device":"/mic","volume":0,"reduction":101}');
  assert.equal(prefs.mode, undefined);
  assert.equal(prefs.push, true);
  assert.equal(prefs.volume, 0);
  assert.equal(prefs.reduction, 100);
  assert.equal(voicePreferences("{").volume, 100);
});

test("push-to-talk cannot start while typing, composing, or in a dialog", () => {
  const key = { code: "KeyV" };
  assert.ok(canHoldToTalk(key, false));
  for (const other of [{ isComposing:true }, { repeat:true }, { ctrlKey:true },
    { target:{ tagName:"TEXTAREA" } }, { target:{ tagName:"INPUT" } }, { target:{ isContentEditable:true } }]) {
    assert.equal(canHoldToTalk({ ...key, ...other }, false), false);
  }
  assert.equal(canHoldToTalk(key, true), false);
});

test("duplicate aliases retain independent listener settings", () => {
  const rows = namedSpeakers([{ peer:"12345678", muted:true },{ peer:"22345679", muted:false }], () => "Lee");
  assert.notEqual(rows[0].label, rows[1].label);
  assert.deepEqual(rows.map(r => [r.peer,r.muted]), [["12345678",true],["22345679",false]]);
});
