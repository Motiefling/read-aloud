/** Add a book, by its link or from a file. */
import { explain } from "../actions.js";
import { h } from "../dom.js";
import { toast } from "./toast.js";
import { pill } from "./buttons.js";
import { sheet } from "./sheet.js";
import { byFile } from "./add-by-file.js";
import { byLink } from "./add-by-link.js";

const WAYS = { link: { name: "Link", make: byLink }, file: { name: "File", make: byFile } };

/** `added` runs after it worked, to redraw the screen underneath. */
export function addSheet(added) {
  const wrong = h("p", { class: "wrong", role: "alert" });
  const go = h("button", { class: "btn main", disabled: true }, "Add to shelf");
  let adding = false;
  const say = (words) => { wrong.textContent = words; };
  const check = () => {
    go.disabled = adding || !ways[way].ready();
    if (!adding) go.textContent = ways[way].button?.() ?? "Add to shelf";
  };

  // Both are made once and kept, so looking at the other one loses nothing.
  const ways = Object.fromEntries(Object.entries(WAYS).map(([k, { make }]) => [k, make({ say, check: () => check() })]));
  let way = "link";
  const pills = h("div", { class: "choices start", role: "group", "aria-label": "Add from" });
  const body = h("div", { class: "ask" });
  const show = (to) => {
    way = to;
    say("");
    pills.replaceChildren(...Object.entries(WAYS).map(([k, { name }]) => pill(name, k === way, () => { if (!adding && k !== way) { show(k); pills.querySelector("[aria-pressed=true]").focus(); } })));
    body.replaceChildren(...ways[way].parts);
    check();
  };

  const submit = async (e) => {
    e.preventDefault();
    if (go.disabled) return;
    adding = go.disabled = true;
    say("");
    go.textContent = "Adding";
    try {
      const { workId, known, scanPages, words } = await ways[way].add();
      close();
      toast(words ?? (known ? ways[way].known : scanPages ? "Added. It’s a scan, so its pages are read first. The book’s page shows how far it is." : "Added to your shelf and the queue"),
        { name: "Open", go: () => { location.hash = `#/book/${encodeURIComponent(workId)}`; } });
      added?.();
    } catch (error) {
      adding = false;
      check();
      say(explain(error)); // a toast would be hidden behind the sheet
    }
  };

  show(way);
  const close = sheet("Add a book", pills, h("form", { class: "ask", onsubmit: submit }, body, wrong, go));
  ways.link.focus();
}
