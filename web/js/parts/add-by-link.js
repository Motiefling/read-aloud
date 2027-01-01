/** The link half of adding a book. A new one starts fetching and joins the queue. A link to a site that can't be read is
 *  kept as a bookmark instead. */
import * as api from "../api.js";
import { h } from "../dom.js";
import { bareHost, siteOf, webAddress } from "../links.js";
import { shareBox } from "./share-box.js";

export function byLink({ check }) {
  let sites; // empty: not known to the server either, so it decides
  let works = ""; // which they are, in a sentence
  const looked = () => {
    const url = bookmarkable();
    chaptersLine.hidden = startLine.hidden = Boolean(url);
    titleLine.hidden = !url;
    share.line.hidden = !startsPrivate();
    const words = url ? `${bareHost(url)} isn’t supported yet, so this will be placed on your shelf as a bookmark and not queued.` : works;
    if (hint.textContent !== words) hint.textContent = words; // or it would be read out again at every key
    later.hidden = Boolean(url) || !(startAt() > 1);
    check();
  };
  const link = h("input", {
    type: "text", inputmode: "url", autocapitalize: "none", autocomplete: "off", spellcheck: "false",
    placeholder: "https://", oninput: looked,
  });
  const chapters = h("input", { inputmode: "numeric", placeholder: "All of them", oninput: check });
  const start = h("input", { inputmode: "numeric", placeholder: "1", oninput: () => looked() });
  const title = h("input", { maxlength: 300, autocomplete: "off", placeholder: "Optional" });
  const chaptersLine = h("label", {}, "How many chapters", chapters);
  const startLine = h("label", {}, "Start from chapter", start);
  const later = h("p", { class: "muted hint", hidden: true }, "The chapters before it are listed as skipped. You can get them later.");
  const titleLine = h("label", { hidden: true }, "Title", title);
  const hint = h("p", { class: "muted hint", role: "status" });

  const share = shareBox();
  share.line.hidden = true;

  const startsPrivate = () => {
    const url = webAddress(link.value);
    return Boolean(url && siteOf(url, sites ?? [])?.starts_private);
  };
  /** The address, if it is one of a site that can't be read. */
  const bookmarkable = () => {
    const url = webAddress(link.value);
    return url && sites?.length > 0 && !siteOf(url, sites) ? url : null;
  };
  const numberIn = (input) => (input.value.trim() === "" ? null : Number(input.value));
  const startAt = () => numberIn(start);
  const fine = (n) => n === null || (Number.isInteger(n) && n > 0);
  const ready = () => Boolean(bookmarkable() || (webAddress(link.value) && fine(numberIn(chapters)) && fine(startAt())));

  const loadSites = async () => {
    sites = await api.sites();
    if (sites.length) works = `Works with ${new Intl.ListFormat("en").format(sites.map((s) => s.site))}.`;
    looked();
  };
  loadSites().catch(() => {}); // asked again when the link is added
  return {
    parts: [h("label", {}, "Link to the book", link), hint, startLine, later, chaptersLine, titleLine, share.line],
    known: "This book was added before, so it’s on your shelf now",
    ready, focus: () => link.focus(),
    button: () => (bookmarkable() ? "Add bookmark" : "Add to shelf"),
    add: async () => {
      if (!sites) await loadSites(); // or a bookmark would be queued as a book
      const url = bookmarkable();
      if (!url) return api.addByLink(webAddress(link.value).href, numberIn(chapters), { start: startAt() > 1 ? startAt() : undefined, share: startsPrivate() && share.ticked() });
      return { ...await api.addBookmark(url.href, title.value.trim() || null), words: "It’s with the bookmarks at the bottom of your shelf" };
    },
  };
}
