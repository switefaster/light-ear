import { test } from "node:test";
import assert from "node:assert/strict";
import { clipboardSong, filterParts, partInput, readQueueClipboard } from "./queueInput.js";

test("macOS queue autofill never requests WebKit's Paste menu", async () => {
  let webReads = 0;
  const clipboard = { readText: async () => { webReads++; return "unexpected"; } };
  const mac = { platform: "MacIntel", clipboard };
  const link = "https://www.bilibili.com/video/BV196Ex61ES1?p=2";
  let command;
  const text = await readQueueClipboard(async name => { command = name; return link; }, mac);
  assert.equal(command, "read_clipboard_text");
  assert.equal(clipboardSong(text), "BV196Ex61ES1?p=2");
  assert.equal(await readQueueClipboard(async () => "", mac), "");
  const noText = async () => { throw new Error("no text on clipboard"); };
  assert.equal(await readQueueClipboard(noText, mac), "");
  assert.equal(await readQueueClipboard(noText, { userAgent: "Mozilla/5.0 (Macintosh; Intel Mac OS X)", clipboard }), "");
  assert.equal(webReads, 0);
});

test("other desktops only fall back to the WebView when native text is unavailable", async () => {
  let webReads = 0;
  const browser = { platform: "Linux x86_64", clipboard: {
    readText: async () => { webReads++; return "BV196Ex61ES1"; },
  } };
  assert.equal(await readQueueClipboard(async () => "", browser), "");
  assert.equal(webReads, 0);
  const failed = async () => { throw new Error("native read failed"); };
  assert.equal(await readQueueClipboard(failed, browser), "BV196Ex61ES1");
  assert.equal(webReads, 1);
  assert.equal(await readQueueClipboard(failed, { platform: "Win32", clipboard: { readText: failed } }), "");
});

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
