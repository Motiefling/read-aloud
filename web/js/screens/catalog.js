/** Every book the caller may see. The server does the searching, filtering and sorting. */
import { act } from "../actions.js";
import * as api from "../api.js";
import { h } from "../dom.js";
import { count } from "../format.js";
import { addSheet } from "../parts/add-sheet.js";
import { button, pill } from "../parts/buttons.js";
import { cover } from "../parts/cover.js";
import { icon } from "../parts/icons.js";
import { loading, notice, problem } from "../parts/notice.js";
import { size } from "../shelf-model.js";

const TYPING_MS = 250; // wait for a pause in the typing before asking the server
const SORTS = [["title", "By title"], ["newest", "Newest first"], ["longest", "Longest first"]];
const bookUrl = (b) => `#/book/${encodeURIComponent(b.work_id)}`;

export function catalog({ signal }) {
  let asked = 0; // only the newest question's answer is shown
  let timer;
  let tag = ""; // "" for every book
  const list = h("ul", {});
  const rest = h("div", {});
  const add = () => addSheet(() => search());
  const input = h("input", {
    type: "search", "aria-label": "Search the catalog", placeholder: "Search every book",
    oninput: () => { clearTimeout(timer); timer = setTimeout(search, TYPING_MS); },
  });

  const sort = h("select", { "aria-label": "Sort", onchange: () => search() }, SORTS.map(([value, name]) => h("option", { value }, name)));
  const pills = h("div", { class: "pills", role: "group", "aria-label": "Show", hidden: true });
  const find = () => ({ q: input.value.trim(), sort: sort.value, ...(tag && { tag }) });

  /** Without them the catalog still works, so a failure here says nothing. */
  async function loadTags() {
    const tags = (await api.catalogTags().catch(() => [])).map((t) => t.tag);
    if (signal.aborted) return;
    const choose = (t) => { tag = t; show(); pills.querySelector('[aria-pressed="true"]').focus(); search(); };
    const show = () => pills.replaceChildren(...["", ...tags].map((t) => pill(t || "All", t === tag, () => choose(t))));
    pills.hidden = !tags.length;
    show();
  }

  async function search() {
    const mine = ++asked;
    if (!list.children.length) rest.replaceChildren(loading("Loading the catalog"));
    try {
      const { total, works } = await api.catalog(find(), 0);
      if (mine !== asked || signal.aborted) return;
      list.replaceChildren(...works.map(row));
      after(total);
    } catch (error) {
      if (mine !== asked || signal.aborted) return;
      list.replaceChildren();
      rest.replaceChildren(problem(error, search));
    }
  }

  async function more() {
    const mine = asked;
    const from = list.children.length;
    await act(api.catalog(find(), from), ({ total, works }) => {
      if (mine !== asked || signal.aborted || list.children.length !== from) return; // or a second tap got here first
      list.append(...works.map(row));
      after(total);
      list.children[from]?.querySelector("a.title").focus(); // the button it was on may be gone
    });
  }

  function after(total) {
    const shown = list.children.length;
    if (shown < total) rest.replaceChildren(button(`Show more (${count(total - shown)} left)`, { onclick: more }));
    else if (shown) rest.replaceChildren();
    else if (input.value.trim() || tag) rest.replaceChildren(h("p", { class: "muted", role: "status" }, input.value.trim() ? "No book in the catalog matches. You can add it by its link." : "No book has this tag any more."));
    else rest.replaceChildren(notice("The catalog is empty", "Add the first book by its link.", button("Add a new book", { main: true, onclick: add })));
  }

  signal.addEventListener("abort", () => clearTimeout(timer));
  search();
  loadTags();
  return h("main", { class: "screen catalog" },
    h("div", { class: "top" }, h("h1", {}, "Catalog"), h("button", { class: "pill", type: "button", onclick: add }, "Add a new book")),
    h("div", { class: "find" }, input, sort), pills, list, rest);
}

function row(b) {
  const place = h("div", {});
  const mine = () => h("a", { class: "mine", href: bookUrl(b), "aria-label": `${b.title} is on your shelf. Open it` }, icon("check", 20), "On your shelf");
  const addIt = h("button", {
    class: "pill", type: "button", "aria-label": `Add ${b.title} to your shelf`,
    onclick: async () => {
      addIt.disabled = true;
      if (await act(api.addToShelf(b.work_id), "Added to your shelf")) {
        const link = mine();
        place.replaceChildren(link);
        link.focus();
      } else addIt.disabled = false;
    },
  }, "Add to shelf");
  place.append(b.in_library ? mine() : addIt);
  return h("li", {}, h("a", { href: bookUrl(b), tabindex: "-1", "aria-hidden": "true" }, cover(b, 64)),
    h("div", { class: "about" }, h("a", { class: "title", href: bookUrl(b) }, h("h2", {}, b.title)),
      h("span", { class: "muted" }, size(b)), b.tags?.length > 0 && h("span", { class: "muted tags" }, b.tags.join(", ")), place));
}
