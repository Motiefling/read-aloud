import { explain } from "../actions.js";
import * as api from "../api.js";
import { h } from "../dom.js";
import { addSheet } from "../parts/add-sheet.js";
import { button, iconButton, pill } from "../parts/buttons.js";
import { bookmarks } from "../parts/bookmarks.js";
import { cover } from "../parts/cover.js";
import { icon } from "../parts/icons.js";
import { loading, notice, problem } from "../parts/notice.js";
import { toast } from "../parts/toast.js";
import { player } from "../player/player.js";
import { showPlayer } from "../navigate.js";
import { wide } from "../wide.js";
import { current, filters, inOrder, matches, note, place, unfinished } from "../shelf-model.js";

const CHECK_EVERY_MS = 15_000;
const SOON_MS = 5000; // while a book has no chapters yet
const bookUrl = (b) => `#/book/${encodeURIComponent(b.work_id)}`;

export function shelf({ signal }) {
  const body = h("div", { class: "shelf" });
  const screen = h("main", { class: "screen" }, body);
  const links = { open: false, ticked: new Set() }; // stays when the shelf is loaded again
  const load = async () => {
    body.replaceChildren(top(), loading("Loading your shelf"));
    try {
      const books = await api.shelf();
      body.replaceChildren(...(books.length ? full(books, load, signal, links) : empty(load)));
    } catch (error) {
      body.replaceChildren(top(), problem(error, load));
    }
  };
  load();
  return screen;
}

const top = (...tools) => h("div", { class: "top" }, h("h1", {}, "Your shelf"), ...tools);

const empty = (reload) => [top(), notice("Nothing here yet", "Pick something from the catalog, or add your own by link or from a file.",
  button("Browse the catalog", { main: true, href: "#/catalog" }), button("Add a book", { onclick: () => addSheet(reload) }))];

function full(all, reload, signal, links) {
  const [books, kept] = [all.filter((b) => !b.bookmark), all.filter((b) => b.bookmark)];
  const view = { words: "", filter: "All" };
  const list = h("div", { class: "shelf" });
  const now = current(books);
  const hero = now && currentBook(now, signal);

  const show = () => {
    const searching = view.words.trim() !== "" || view.filter !== "All";
    const found = inOrder(books).filter((b) => (searching ? matches(b, view.words, view.filter) : b !== now || wide.matches));
    const marked = inOrder(kept).filter((b) => !searching || matches(b, view.words, view.filter));
    list.replaceChildren(...[
      !searching && !wide.matches && hero, // on a wide window it is in the player already
      (found.length > 0 || !searching) && h("ul", { class: "books" }, found.map(smallBook), !searching && h("li", {}, addBook(reload))),
      marked.length > 0 && bookmarks(marked, { searching, state: links, reload }),
      !found.length && !marked.length && searching && h("p", { class: "muted", role: "status" }, "No books on your shelf match. ",
        h("button", { class: "link", type: "button", onclick: reset }, "Clear the search")),
    ].filter(Boolean));
    pills.replaceChildren(...filters(all).map((name) =>
      pill(name, view.filter === name, () => { view.filter = name; show(); pills.querySelector('[aria-pressed="true"]').focus(); })));
  };
  const reset = () => { view.words = input.value = ""; view.filter = "All"; show(); input.focus(); };

  const input = h("input", {
    type: "search", "aria-label": "Search your shelf", placeholder: "Title or tag",
    oninput: () => { view.words = input.value; show(); },
  });
  const pills = h("div", { class: "pills", role: "group", "aria-label": "Show" });
  const search = h("div", { class: "search", hidden: true }, input, pills);
  const toggle = iconButton("search", "Search and filter", () => {
    search.hidden = !search.hidden;
    toggle.setAttribute("aria-expanded", String(!search.hidden));
    if (search.hidden) { view.words = input.value = ""; view.filter = "All"; show(); } else input.focus();
  }, { "aria-expanded": "false" });

  show();
  wide.addEventListener("change", show, { signal });
  keepUp(books, list, show, signal);
  return [top(toggle), search, list];
}

/** Chapters arrive and get narrated while the shelf is open. Only the lines under the covers change: the books keep
 *  their places, and so does the keyboard. A book whose title or cover has come is drawn again. */
function keepUp(books, list, show, signal) {
  let timer;
  const later = () => {
    const open = unfinished(books);
    if (open.length && !signal.aborted) timer = setTimeout(check, open.some((b) => !b.sections) ? SOON_MS : CHECK_EVERY_MS);
  };
  const check = async () => {
    if (!list.isConnected) return; // the shelf was loaded again, and keeps itself up
    try {
      if (!document.hidden) {
        const fresh = new Map((await api.shelf()).map((b) => [b.work_id, b]));
        const named = [];
        for (const b of books) {
          const { sections, last_number, status_counts, acquire_state, problem, title, cover_url } = fresh.get(b.work_id) ?? b;
          Object.assign(b, { sections, last_number, status_counts, acquire_state, problem });
          if (title !== b.title || cover_url !== b.cover_url) named.push([b, { title, cover_url }]);
        }
        if (named.length && !list.contains(document.activeElement)) {
          for (const [b, now] of named) Object.assign(b, now);
          show();
        }
        for (const line of list.querySelectorAll("[data-note]")) {
          const text = note(books.find((b) => b.work_id === line.dataset.note));
          if (line.textContent !== text) line.textContent = text;
        }
      }
    } catch { /* the next check tries again */ }
    later();
  };
  later();
  signal.addEventListener("abort", () => clearTimeout(timer));
}

function currentBook(b, signal) {
  let known;
  const resume = async () => {
    try {
      const same = player.book?.work_id === b.work_id;
      if (same) player.play();
      else {
        const found = await player.resume(b, { section: known, signal });
        if (found === false) toast("That chapter isn’t ready to play");
        if (!found) return;
      }
      showPlayer();
    } catch (error) { toast(explain(error)); }
  };
  const [chapter, left] = place(b).map((text) => h("span", { class: "muted" }, text));
  api.section(b.progress.section_id).then(
    (section) => { known = section; left.textContent = place(b, section)[1]; },
    () => {}, // only the time left is missing; the book still resumes
  );
  return h("section", { class: "current", "aria-label": "Listening now" },
    h("a", { href: bookUrl(b), tabindex: "-1", "aria-hidden": "true" }, cover(b, 140)),
    h("div", { class: "about" },
      h("a", { class: "words", href: bookUrl(b) }, h("h2", {}, b.title), chapter, left),
      button("Resume", { main: true, icon: "play", onclick: resume })));
}

const smallBook = (b) => h("li", {}, h("a", { class: "book", href: bookUrl(b) },
  cover(b, 102), h("h3", {}, b.title), h("span", { class: "muted", "data-note": b.work_id }, note(b))));

const addBook = (reload) => h("button", { class: "add", type: "button", onclick: () => addSheet(reload) }, icon("add"), "Add a book", h("span", {}, "Link or file"));
