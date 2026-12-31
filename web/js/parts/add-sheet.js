/** Add a book by its link. A new one starts fetching and joins the queue. */
import { explain } from "../actions.js";
import * as api from "../api.js";
import { h } from "../dom.js";
import { siteOf, webAddress } from "../links.js";
import { sheet } from "./sheet.js";
import { toast } from "./toast.js";

/** `added` runs after it worked, to redraw the screen underneath. */
export function addSheet(added) {
  let adding = false;
  let sites = []; // none known: any link may be tried, and the server decides
  const link = h("input", {
    type: "text", inputmode: "url", autocapitalize: "none", autocomplete: "off", spellcheck: "false",
    placeholder: "https://", oninput: () => { wrong.textContent = ""; check(); },
  });
  const chapters = h("input", { inputmode: "numeric", placeholder: "All of them", oninput: () => check() });
  const hint = h("p", { class: "muted hint" });
  const wrong = h("p", { class: "wrong", role: "alert" });
  const go = h("button", { class: "btn main", disabled: true }, "Add to shelf");

  const howMany = () => (chapters.value.trim() === "" ? null : Number(chapters.value));
  function check() {
    const url = webAddress(link.value);
    const unknown = url && sites.length > 0 && !siteOf(url, sites);
    if (unknown) wrong.textContent = `Books can’t be added from ${url.host} yet.`;
    const many = howMany();
    go.disabled = adding || !url || unknown || !(many === null || (Number.isInteger(many) && many > 0));
  }

  const submit = async (e) => {
    e.preventDefault();
    if (go.disabled) return;
    adding = go.disabled = true;
    go.textContent = "Adding";
    try {
      const { workId, known } = await api.addByLink(webAddress(link.value).href, howMany());
      close();
      toast(known ? "Already in the catalog, so it’s on your shelf now" : "Added to your shelf and the queue",
        { name: "Open", go: () => { location.hash = `#/book/${encodeURIComponent(workId)}`; } });
      added?.();
    } catch (error) {
      go.textContent = "Add to shelf";
      adding = false;
      check();
      wrong.textContent = explain(error); // a toast would be hidden behind the sheet
    }
  };

  const close = sheet("Add a book", h("form", { class: "ask", onsubmit: submit },
    h("label", {}, "Link to the book", link), hint, wrong,
    h("label", {}, "How many chapters", chapters), go));
  link.focus();
  api.sites().then((found) => {
    sites = found;
    if (sites.length) hint.textContent = `Works with ${new Intl.ListFormat("en").format(sites.map((s) => s.site))}.`;
    check();
  }, () => {});
}
