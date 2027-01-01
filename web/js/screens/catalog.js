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
const SORTS = [["title", "By title"], ["played", "Last played"], ["newest", "Newest first"], ["oldest", "Oldest first"], ["longest", "Longest first"]];
/** Stays while the app is open, so coming back from a book shows the same list. `tags`: tag -> "tag" (must have) or "without". */
const chosen = { sort: "title", tags: new Map() };
const bookUrl = (b) => `#/book/${encodeURIComponent(b.work_id)}`;

export function catalog({ signal }) {
  let asked = 0; // only the newest question's answer is shown
  let timer;
  const list = h("ul", {});
  const rest = h("div", {});
  const add = () => addSheet(() => search());
  const input = h("input", {
    type: "search", "aria-label": "Search the catalog", placeholder: "Search every book",
    oninput: () => { clearTimeout(timer); timer = setTimeout(search, TYPING_MS); },
  });

  const sort = h("select", { "aria-label": "Sort", onchange: () => { chosen.sort = sort.value; search(); } },
    SORTS.map(([value, name]) => h("option", { value, selected: value === chosen.sort }, name)));
  const pills = h("div", { class: "pills", role: "group", "aria-label": "Tags" });
  const hint = h("p", { class: "muted" }, "Tap a tag again to hide its books instead.");
  const tags = h("div", { class: "by-tag", hidden: true }, pills, hint);
  const find = () => [["q", input.value.trim()], ["sort", chosen.sort], ...[...chosen.tags].map(([tag, how]) => [how, tag])];

  /** Without them the catalog still works, so a failure here says nothing. */
  async function loadTags() {
    const known = (await api.catalogTags().catch(() => [])).map((t) => t.tag);
    if (signal.aborted) return;
    for (const tag of chosen.tags.keys()) if (!known.includes(tag)) known.push(tag); // or it couldn’t be switched off
    const next = (tag) => { // must have it, must not have it, doesn’t matter
      const how = chosen.tags.get(tag);
      if (how === "without") chosen.tags.delete(tag);
      else chosen.tags.set(tag, how ? "without" : "tag");
    };
    const show = () => {
      pills.replaceChildren(...["", ...known].map((tag, i) => {
        const how = chosen.tags.get(tag);
        const one = pill(tag ? `${how === "without" ? "Not " : ""}${tag}` : "All", tag ? Boolean(how) : !chosen.tags.size, () => {
          if (tag) next(tag); else chosen.tags.clear();
          show();
          pills.children[i].focus();
          search();
        });
        one.classList.toggle("without", how === "without");
        return one;
      }));
      hint.hidden = ![...chosen.tags.values()].includes("tag");
    };
    tags.hidden = !known.length;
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
    else if (input.value.trim() || chosen.tags.size) rest.replaceChildren(h("p", { class: "muted", role: "status" }, input.value.trim() ? "No book in the catalog matches. You can add it by its link." : "No book fits these tags."));
    else rest.replaceChildren(notice("The catalog is empty", "Add the first book by its link.", button("Add a new book", { main: true, onclick: add })));
  }

  signal.addEventListener("abort", () => clearTimeout(timer));
  search();
  loadTags();
  return h("main", { class: "screen catalog" },
    h("div", { class: "top" }, h("h1", {}, "Catalog"), h("button", { class: "pill", type: "button", onclick: add }, "Add a new book")),
    h("div", { class: "find" }, input, sort), tags, list, rest);
}

function tagLine({ tags = [], catalog_tags: shared = [] }) {
  const own = tags.filter((t) => !shared.includes(t));
  const parts = [shared.join(", "), own.length > 0 && `Yours: ${own.join(", ")}`].filter(Boolean);
  return parts.length > 0 && h("span", { class: "muted tags" }, parts.join(" · "));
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
      h("span", { class: "muted" }, size(b)), tagLine(b), place));
}
