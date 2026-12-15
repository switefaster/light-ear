import { test } from "node:test";
import assert from "node:assert/strict";
import { clipboardSong, filterParts, partInput } from "./queueInput.js";

test("clipboard suggestions keep only the video identity and explicit part", () => {
  const video = "https://www.bilibili.com/video/BV196Ex61ES1/?share_source=copy_link&p=12&t=30";
  assert.equal(clipboardSong(`分享【${video}】`), "BV196Ex61ES1?p=12");
  assert.equal(clipboardSong("https://m.bilibili.com/video/bv196Ex61ES1?P=1&share=1"), "BV196Ex61ES1?p=1");
  assert.equal(clipboardSong("www.bilibili.com/video/BV196Ex61ES1?spm_id_from=333.1"), "BV196Ex61ES1");
  assert.equal(clipboardSong("分享 BV196Ex61ES1"), "BV196Ex61ES1");
  assert.equal(clipboardSong("BV196Ex61ES1?t=30&p=3#reply"), "BV196Ex61ES1?p=3");
  assert.equal(clipboardSong(video + "&p=1"), "BV196Ex61ES1?p=12&p=1");
  assert.equal(clipboardSong("BV196Ex61ES1?p="), "BV196Ex61ES1?p=");
});

test("NetEase links become exact decimal IDs and short links keep redirect parameters", () => {
  assert.equal(clipboardSong("分享 https://bili2233.cn/abc，来自哔哩哔哩"), "bili2233.cn/abc");
  assert.equal(clipboardSong("https://b23.tv/one?key=someToken&p=5"), "b23.tv/one?key=someToken&p=5");
  assert.equal(clipboardSong("https://music.163.com/#/song?id=420664&userid=88"), "420664");
  assert.equal(clipboardSong("https://y.music.163.com/m/song?user=12&id=9007199254740993"), "9007199254740993");
  assert.equal(clipboardSong("https://music.163.com/song/420664/"), "420664");
  assert.equal(clipboardSong("分享歌曲 https://163cn.tv/test"), "163cn.tv/test");
});

test("autofill excludes unrelated links and arbitrary numbers", () => {
  assert.equal(clipboardSong("https://music.163.com/playlist?id=420664"), "");
  assert.equal(clipboardSong("https://www.bilibili.com.evil.test/video/BV196Ex61ES1"), "");
  assert.equal(clipboardSong("example.org/video/BV196Ex61ES1?p=1"), "");
  assert.equal(clipboardSong("123456"), "");
  assert.equal(clipboardSong("unrelated text"), "");
});

test("filtering parts keeps the original one-based number for the queue request", () => {
  const parts = [{ number: 1, title: "Intro" }, { number: 12, title: "Finale" }];
  for (const query of ["12", "p12", " P12 ", "final"]) {
    const options = filterParts(parts, query);
    assert.deepEqual(options, [parts[1]]);
    assert.equal(partInput("BV196Ex61ES1", options[0].number), "BV196Ex61ES1?p=12");
  }
  assert.deepEqual(filterParts(parts, "missing"), []);
  assert.deepEqual(filterParts(parts, ""), parts);
});
