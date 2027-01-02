/** Chapters somebody takes out of their own copy of a book, because they are no chapters: author's notes that were posted
 *  by themselves. The others with the book keep them, and nothing is deleted (D56). */
import { act } from "../actions.js";
import * as api from "../api.js";
import { isNumbered, nameOf, numberOf, titleOf } from "../chapters.js";
import { h } from "../dom.js";
import { count, minutes } from "../format.js";
import { player } from "../player/player.js";
import { button } from "./buttons.js";
import { sheet } from "./sheet.js";
import { toast } from "./toast.js";

const chapters = (n) => `${count(n)} ${n === 1 ? "chapter" : "chapters"}`;

/** `change`: {remove: [section ids], keep: [section ids]}. `done` gets the book's lists of removed and suggested ones. */
async function change(b, changes, said, done) {
  let lists;
  if (!await act(api.changeRemoved(b.work_id, changes), (answer) => { lists = answer; })) return;
  player.listChanged(b.work_id).catch(() => {}); // it looks again at the end of the chapter
  done(lists);
  toast(...said);
}

/** `name`: what to call it, if it is only one. */
export function removeChapters(b, ids, done, { name, keep = [] } = {}) {
  const undo = () => change(b, { keep: ids }, [ids.length === 1 ? "It’s back" : "They’re back"], done);
  return change(b, { remove: ids, keep }, [`Removed ${ids.length === 1 && name ? name : chapters(ids.length)}, only for you`, { name: "Undo", go: undo }], done);
}

/** A sheet of chapters to tick. `go` gets the ticked ids and the others. */
function choose(title, words, found, ticked, label, go, ...more) {
  const ticks = found.map((c) => h("input", { type: "checkbox", value: c.section_id, checked: ticked, onchange: () => show() }));
  const main = button("", { main: true, onclick: () => { close(); go(ids(true), ids(false)); } });
  const ids = (on) => ticks.filter((t) => t.checked === on).map((t) => t.value);
  const show = () => { const n = ids(true).length; main.textContent = label(n); main.disabled = !n; };
  const row = (c, i) => h("label", { class: "check" }, ticks[i], found.some(isNumbered) && h("span", { class: "number" }, isNumbered(c) ? count(numberOf(c)) : ""),
    h("span", {}, titleOf(c), h("span", { class: "muted below" }, about(c))));
  const close = sheet(title, h("div", { class: "ask" }, h("p", { class: "muted" }, words),
    h("div", { class: "pick", role: "group", "aria-label": title, tabindex: 0 }, found.map(row)), main,
    ...more.map(({ name, go: other }) => button(name, { onclick: () => { close(); other(); } }))));
  show();
}

/** Where a chapter without a number is, and how long it is. */
function about(c) {
  const length = c.duration_s ? c.duration_s < 60 ? "under a minute" : `${minutes(c.duration_s, 1)} min` : c.chars ? `${count(c.chars)} characters` : "";
  return [!isNumbered(c) && (numberOf(c) ? `after chapter ${count(numberOf(c))}` : "at the start"), length].filter(Boolean).join(", ");
}

const look = (b, found, done) => choose("Probably not chapters",
  "They have no number, a title like a notice, or are much shorter than the rest. Ones you don’t tick stay, and aren’t suggested again.", found, true,
  (n) => `Remove ${chapters(n)}`, (remove, keep) => removeChapters(b, remove, done, { keep, name: nameOf(found.find((c) => c.section_id === remove[0])) }),
  { name: "Keep them all", go: () => change(b, { keep: found.map((c) => c.section_id) }, ["They stay"], done) });

const putBack = (b, found, done) => choose("Removed chapters", "Gone only for you. Tick the ones you want back.", found, false,
  (n) => (n ? `Put back ${chapters(n)}` : "Put back"), (ids) => change(b, { keep: ids }, [`Put back ${chapters(ids.length)}`], done));

/** The lines above the chapter list. `lists`: {removed, suggested}. */
export function removedLines(b, { removed = [], suggested = [] }, done) {
  const line = (words, name, label, go) => h("div", { class: "skipped" }, h("span", { class: "muted" }, words),
    h("button", { class: "link", type: "button", "aria-label": label, onclick: go }, name));
  return [
    suggested.length > 0 && line(`${chapters(suggested.length)} may be ${suggested.length === 1 ? "an author’s note" : "author’s notes"}`, "Look", "Look at likely author’s notes", () => look(b, suggested, done)),
    removed.length > 0 && line(`${chapters(removed.length)} removed`, "Show", "Show removed chapters", () => putBack(b, removed, done)),
  ].filter(Boolean);
}

/** Ticking chapters in the list itself. `redraw` shows that it began or ended, and `say` how many there are. */
export function picking(b, { redraw, say }, done) {
  let chosen = null; // section id -> what to call it
  const stop = () => { chosen = null; redraw(); };
  return {
    get on() { return chosen !== null; },
    start(section) { chosen = new Map(section ? [[section.id, nameOf(section)]] : []); redraw(); },
    /** A row's contents while picking. */
    row: (section) => [h("label", { class: "open" },
      h("input", { type: "checkbox", checked: chosen.has(section.id), onchange: (e) => {
        if (e.target.checked) chosen.set(section.id, nameOf(section)); else chosen.delete(section.id);
        say();
      } }),
      h("span", { class: "number" }, isNumbered(section) ? count(numberOf(section)) : ""), h("span", { class: "title" }, titleOf(section)))],
    /** What stands above the list meanwhile. */
    line: () => h("div", { class: "skipped", role: "group", "aria-label": "Remove chapters" },
      h("span", { class: "muted", "aria-live": "polite" }, chosen.size ? `${chapters(chosen.size)} ticked` : "Tick the ones to remove"),
      h("button", { class: "link", type: "button", disabled: !chosen.size, onclick: () => {
        const [ids, [name]] = [[...chosen.keys()], [...chosen.values()]];
        stop();
        removeChapters(b, ids, done, { name });
      } }, "Remove"),
      h("button", { class: "link", type: "button", onclick: stop }, "Cancel")),
  };
}
