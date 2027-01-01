/** Reading a pasted link. No DOM in here. */

/** The address as a URL, or null. People leave out https:// when they type one. */
export function webAddress(text) {
  const words = text.trim();
  if (!words || /\s/.test(words)) return null;
  try {
    const url = new URL(/^[a-z]+:\/\//i.test(words) ? words : `https://${words}`);
    return /^https?:$/.test(url.protocol) && /\.[a-z]/i.test(url.hostname) ? url : null;
  } catch {
    return null;
  }
}

/** Where a book can be read on its own site, or undefined: a book from a file has no such place. */
export const originalOf = (book) => (book.sources ?? []).map((s) => webAddress(s.page_url ?? "")).find(Boolean);

/** As people know it: without "www.". */
export const bareHost = (url) => url.host.replace(/^www\./, "");

/** The site the server knows this address as, compared the way the server does it. */
export function siteOf(url, sites) {
  const host = bareHost(url);
  return sites.find((s) => s.site === host || s.aliases.includes(host));
}
