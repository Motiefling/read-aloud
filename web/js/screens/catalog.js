/** Every book the caller may see, by title, with a search the server does. */
import { act } from "../actions.js";
import * as api from "../api.js";
import { h } from "../dom.js";
import { count } from "../format.js";
import { addSheet } from "../parts/add-sheet.js";
import { button } from "../parts/buttons.js";
import { cover } from "../parts/cover.js";
import { icon } from "../parts/icons.js";
import { loading, notice, problem } from "../parts/notice.js";
import { size } from "../shelf-model.js";

const TYPING_MS = 250; // wait for a pause in the typing before asking the server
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

  async function search() {
    const mine = ++asked;
    if (!list.children.length) rest.replaceChildren(loading("Loading the catalog"));
    try {
      const { total, works } = await api.catalog(input.value.trim(), 0);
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
    await act(api.catalog(input.value.trim(), from), ({ total, works }) => {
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
    else if (input.value.trim()) rest.replaceChildren(h("p", { class: "muted", role: "status" }, "No book in the catalog matches. You can add it by its link."));
    else rest.replaceChildren(notice("The catalog is empty", "Add the first book by its link.", button("Add a new book", { main: true, onclick: add })));
  }

  signal.addEventListener("abort", () => clearTimeout(timer));
  search();
  return h("main", { class: "screen catalog" },
    h("div", { class: "top" }, h("h1", {}, "Catalog"), h("button", { class: "pill", type: "button", onclick: add }, "Add a new book")),
    input, list, rest);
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
      h("span", { class: "muted" }, size(b)), place));
}
