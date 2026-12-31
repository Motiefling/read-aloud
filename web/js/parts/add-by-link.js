/** The link half of adding a book. A new one starts fetching and joins the queue. */
import * as api from "../api.js";
import { h } from "../dom.js";
import { siteOf, webAddress } from "../links.js";

export function byLink({ say, check }) {
  let sites = []; // none known: any link may be tried, and the server decides
  const looked = () => {
    const url = webAddress(link.value);
    say(url && unknown(url) ? `Books can’t be added from ${url.host} yet.` : "");
    check();
  };
  const link = h("input", {
    type: "text", inputmode: "url", autocapitalize: "none", autocomplete: "off", spellcheck: "false",
    placeholder: "https://", oninput: looked,
  });
  const chapters = h("input", { inputmode: "numeric", placeholder: "All of them", oninput: check });
  const hint = h("p", { class: "muted hint" });

  const unknown = (url) => sites.length > 0 && !siteOf(url, sites);
  const howMany = () => (chapters.value.trim() === "" ? null : Number(chapters.value));
  const ready = () => {
    const [url, many] = [webAddress(link.value), howMany()];
    return Boolean(url) && !unknown(url) && (many === null || (Number.isInteger(many) && many > 0));
  };

  api.sites().then((found) => {
    sites = found;
    if (sites.length) hint.textContent = `Works with ${new Intl.ListFormat("en").format(sites.map((s) => s.site))}.`;
    if (link.value) looked(); else check();
  }, () => {});
  return {
    parts: [h("label", {}, "Link to the book", link), hint, h("label", {}, "How many chapters", chapters)],
    known: "Already in the catalog, so it’s on your shelf now",
    ready, focus: () => link.focus(),
    add: () => api.addByLink(webAddress(link.value).href, howMany()),
  };
}
