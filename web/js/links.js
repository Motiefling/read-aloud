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

/** The site the server knows this address as, compared the way the server does it. */
export function siteOf(url, sites) {
  const host = url.host.replace(/^www\./, "");
  return sites.find((s) => s.site === host || s.aliases.includes(host));
}
