/** The link half of adding a book. A new one starts fetching and joins the queue. A link to a site that can't be read is
 *  kept as a bookmark instead. */
import * as api from "../api.js";
import { h } from "../dom.js";
import { bareHost, siteOf, webAddress } from "../links.js";

export function byLink({ check }) {
  let sites; // empty: not known to the server either, so it decides
  let works = ""; // which they are, in a sentence
  const looked = () => {
    const url = bookmarkable();
    chaptersLine.hidden = Boolean(url);
    titleLine.hidden = !url;
    const words = url ? `${bareHost(url)} isn’t supported yet, so this will be placed on your shelf as a bookmark and not queued.` : works;
    if (hint.textContent !== words) hint.textContent = words; // or it would be read out again at every key
    check();
  };
  const link = h("input", {
    type: "text", inputmode: "url", autocapitalize: "none", autocomplete: "off", spellcheck: "false",
    placeholder: "https://", oninput: looked,
  });
  const chapters = h("input", { inputmode: "numeric", placeholder: "All of them", oninput: check });
  const title = h("input", { maxlength: 300, autocomplete: "off", placeholder: "Optional" });
  const chaptersLine = h("label", {}, "How many chapters", chapters);
  const titleLine = h("label", { hidden: true }, "Title", title);
  const hint = h("p", { class: "muted hint", role: "status" });

  /** The address, if it is one of a site that can't be read. */
  const bookmarkable = () => {
    const url = webAddress(link.value);
    return url && sites?.length > 0 && !siteOf(url, sites) ? url : null;
  };
  const howMany = () => (chapters.value.trim() === "" ? null : Number(chapters.value));
  const ready = () => {
    const many = howMany();
    return Boolean(bookmarkable() || (webAddress(link.value) && (many === null || (Number.isInteger(many) && many > 0))));
  };

  const loadSites = async () => {
    sites = await api.sites();
    if (sites.length) works = `Works with ${new Intl.ListFormat("en").format(sites.map((s) => s.site))}.`;
    looked();
  };
  loadSites().catch(() => {}); // asked again when the link is added
  return {
    parts: [h("label", {}, "Link to the book", link), hint, chaptersLine, titleLine],
    known: "Already in the catalog, so it’s on your shelf now",
    ready, focus: () => link.focus(),
    button: () => (bookmarkable() ? "Add bookmark" : "Add to shelf"),
    add: async () => {
      if (!sites) await loadSites(); // or a bookmark would be queued as a book
      const url = bookmarkable();
      if (!url) return api.addByLink(webAddress(link.value).href, howMany());
      return { ...await api.addBookmark(url.href, title.value.trim() || null), words: "It’s with the bookmarks at the bottom of your shelf" };
    },
  };
}
