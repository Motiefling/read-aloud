/** The links on the shelf: novels on sites that can't be read yet, folded away at its bottom. Ticked ones can be tried
 *  again, or removed. */
import { act } from "../actions.js";
import * as api from "../api.js";
import { h } from "../dom.js";
import { count } from "../format.js";
import { webAddress } from "../links.js";
import { bookmarkTitle, tried } from "../shelf-model.js";
import { iconButton, OUTSIDE } from "./buttons.js";
import { icon } from "./icons.js";
import { toast } from "./toast.js";

const many = (n) => (n === 1 ? "1 link" : `${count(n)} links`);

/** `found`: those that match a search, which opens the fold. `state` ({open, ticked: Set of work ids}) outlives a redraw. */
export function bookmarks(found, { searching, state, reload }) {
  const readable = found.filter((b) => b.bookmark.supported).length;
  const ticked = () => found.filter((b) => state.ticked.has(b.work_id)).map((b) => b.work_id);

  const boxes = found.map((b) => h("input", {
    type: "checkbox", "aria-label": `Select ${bookmarkTitle(b)}`, checked: state.ticked.has(b.work_id),
    onchange: (e) => { state.ticked[e.target.checked ? "add" : "delete"](b.work_id); show(); },
  }));
  const all = h("input", { type: "checkbox", onchange: () => {
    for (const b of found) state.ticked[all.checked ? "add" : "delete"](b.work_id);
    boxes.forEach((box) => { box.checked = all.checked; });
    show();
  } });
  const chosen = h("span", {}, "");
  const retry = h("button", { class: "word", type: "button", onclick: () => work(api.tryAgain(ticked()), (answer) => toast(tried(answer))) }, "Retry");
  const remove = h("button", { class: "word", type: "button", onclick: () => {
    const ids = ticked();
    const undo = async () => { if (await act(Promise.all(ids.map(api.addToShelf)), "Back on your shelf")) reload(); };
    work(Promise.all(ids.map(api.removeFromShelf)), () => toast(ids.length === 1 ? "Bookmark removed" : `${count(ids.length)} bookmarks removed`, { name: "Undo", go: undo }));
  } }, "Remove");

  function show() {
    const n = ticked().length;
    all.checked = n === found.length;
    all.indeterminate = n > 0 && n < found.length;
    chosen.textContent = n ? `${count(n)} selected` : "Select all";
    retry.disabled = remove.disabled = !n;
  }
  async function work(promise, done) {
    retry.disabled = remove.disabled = true;
    if (await act(promise, done)) { state.ticked.clear(); reload(); } else show();
  }

  show();
  return h("details", {
    class: "fold bookmarks", open: searching || state.open,
    ontoggle: (e) => { if (e.target.isConnected && !searching) state.open = e.target.open; },
  },
  h("summary", {}, h("span", { class: "name" }, "Bookmarks"), h("span", { class: "muted" }, many(found.length), readable > 0 && `, ${count(readable)} can be added now`)),
  h("div", { class: "tools" }, h("label", { class: "check" }, all, chosen), h("div", {}, retry, remove)),
  h("ul", {}, found.map((b, i) => row(b, boxes[i]))));
}

function row(b, box) {
  const url = webAddress(b.bookmark.url);
  const words = [h("h3", {}, bookmarkTitle(b), "\u00a0", icon("external", 14)),
    h("span", { class: "muted" }, b.bookmark.supported ? `${b.bookmark.site} is supported now` : b.bookmark.site)];
  return h("li", {}, h("label", { class: "tick" }, box),
    url ? h("a", { class: "about", href: url.href, ...OUTSIDE }, words) : h("div", { class: "about" }, words),
    iconButton("more", `More for ${bookmarkTitle(b)}`, () => { location.hash = `#/book/${encodeURIComponent(b.work_id)}`; }));
}
