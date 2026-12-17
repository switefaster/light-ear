function compactVideo(bvid, params) {
  // Keep every explicit p, including malformed or conflicting values, for
  // the same validation as a full link in the native resolver.
  const parts = new URLSearchParams();
  for (const [key, value] of params) {
    if (key.toLowerCase() === "p") parts.append("p", value);
  }
  const id = "BV" + bvid.slice(2);
  return parts.has("p") ? `${id}?${parts}` : id;
}

function compactSong(url) {
  const route = url.hash.startsWith("#/") ? new URL(url.hash.slice(1), url.origin) : url;
  const path = route.pathname.replace(/\/+$/, "");
  const id = /^\/(?:m\/)?song$/.test(path)
    ? route.searchParams.get("id")
    : path.match(/^\/song\/(\d+)$/)?.[1];
  return /^\d+$/.test(id) ? id : "";
}

export async function readQueueClipboard(invoke, browser = navigator) {
  try {
    const text = await invoke("read_clipboard_text");
    if (typeof text === "string") return text;
  } catch {
    // Native reads can fail when the clipboard contains only an image or files.
  }

  // On macOS, WebKit can show a native Paste menu for readText() even if
  // contextmenu is canceled. Leave explicit paste to the input's paste event.
  if (browser.platform?.startsWith("Mac") || browser.userAgent?.includes("Macintosh")) return "";
  try {
    return (await browser.clipboard?.readText?.()) ?? "";
  } catch {
    return "";
  }
}

// Autofill is local. Never follow a clipboard URL until Add is pressed.
export function clipboardSong(text) {
  if (!text || text.length > 8192) return "";
  let hasLink = false;
  for (let token of text.split(/[\s<>"'()[\]{},;!，。、；！？“”‘’【】]+/u)) {
    const start = token.search(/https?:\/\//i);
    if (start >= 0) token = token.slice(start);
    else if (!/^[\w.-]+\.\w+\//.test(token)) continue;
    hasLink = true;
    token = token.replace(/[.。]+$/, "");
    try {
      const url = new URL(start >= 0 ? token : "https://" + token);
      if (url.username || url.password || url.port) continue;
      if (["b23.tv", "bili2233.cn", "163cn.tv"].includes(url.hostname) && url.pathname.length > 1) {
        return url.hostname + url.pathname + url.search;
      }
      if (/(^|\.)bilibili\.com$/.test(url.hostname)) {
        const bvid = url.pathname.match(/\/(BV[0-9a-z]{10})(?:\/|$)/i)?.[1];
        if (bvid) return compactVideo(bvid, url.searchParams);
      }
      if (["music.163.com", "y.music.163.com"].includes(url.hostname)) {
        const song = compactSong(url);
        if (song) return song;
      }
    } catch {
      // Clipboard prose may contain other, incomplete links.
    }
  }
  if (hasLink) return "";
  // Avoid automatically putting unrelated numeric clipboard contents such as
  // one-time codes on screen. Explicitly pasted numeric IDs are always accepted.
  const match = text.match(/\b(BV[0-9a-z]{10})\b\/?(?:\?([^\s#，。】]*))?/i);
  return match ? compactVideo(match[1], new URLSearchParams(match[2])) : "";
}

export function partInput(bvid, number) {
  return `${bvid}?p=${number}`;
}

export function filterParts(parts, query) {
  const term = query.trim().toLowerCase();
  if (!term) return parts;
  return parts.filter(part => part.title.toLowerCase().includes(term) ||
    `p${part.number}` === term || String(part.number) === term);
}
