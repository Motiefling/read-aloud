/** Only some chapters or pages of a file. What is in it is asked when somebody wants to choose, since reading a
 *  long PDF takes the server a few seconds. */
import { explain } from "../actions.js";
import * as api from "../api.js";
import { h } from "../dom.js";
import { count, longTime } from "../format.js";
import { parse, write } from "../ranges.js";
import { pill } from "./buttons.js";
import { loading } from "./notice.js";

const SPOKEN = 15; // characters a second at 1x, about
const SCAN_PAGE_S = 5; // to read a page of a scan

export function choosePart({ say, check }) {
  let file = null;
  let some = false;
  let found = null; // {pages, chapters} of this file
  let unit = "chapters";
  const box = { chapters: "", pages: "" }; // what is written, for each
  const el = h("div", { class: "part", hidden: true });

  const total = () => (unit === "pages" ? found.pages : found.chapters.length);
  const chosen = () => (found && parse(box[unit], total())) || new Set();

  function show() {
    el.hidden = !file;
    el.replaceChildren(
      h("div", { class: "choices start", role: "group", "aria-label": "How much of it" },
        pill("All of it", !some, () => { some = false; say(""); show(); }),
        pill("Only a part", some, () => { some = true; show(); if (!found) look(); })),
      ...(some && found ? options() : some ? [loading("Looking into the file. A long PDF can take half a minute.")] : []));
    check();
  }

  async function look() {
    const mine = file;
    say("");
    try {
      const answer = await api.fileContents(mine);
      if (file !== mine) return;
      found = answer;
      unit = found.pages && found.chapters.length < 2 ? "pages" : "chapters";
    } catch (error) {
      if (file !== mine) return;
      some = false;
      say(explain(error));
    }
    show();
  }

  function options() {
    const ticks = [];
    const note = h("p", { class: "muted hint", "aria-live": "polite" });
    const input = h("input", { value: box[unit], placeholder: unit === "pages" ? "47-90, 120" : "3-5, 8", autocomplete: "off",
      oninput: () => { box[unit] = input.value; step(); } });
    const step = () => {
      const now = chosen();
      ticks.forEach((t, i) => { t.checked = now.has(i + 1); });
      const about = unit === "chapters" && now.size
        ? `, about ${longTime([...now].reduce((sum, n) => sum + found.chapters[n - 1].characters, 0) / SPOKEN)} at 1x` : "";
      const scan = found.scan && now.size ? ` This is a scan. Reading it first takes about ${longTime(now.size * SCAN_PAGE_S)}.` : "";
      note.textContent = `${count(now.size)} of ${count(total())} ${unit}${about}.${unit === "pages" ? " Counted from the first page of the file, as a PDF viewer does." : ""}${scan}`;
      check();
    };
    const tick = (c) => {
      const t = h("input", { type: "checkbox", onchange: () => {
        const now = chosen();
        if (t.checked) now.add(c.number); else now.delete(c.number);
        input.value = box.chapters = write(now);
        step();
      } });
      ticks.push(t);
      return h("label", { class: "check" }, t, h("span", { class: "number" }, count(c.number)), h("span", {}, c.title ?? `Chapter ${count(c.number)}`));
    };
    const list = unit === "chapters" && h("div", { class: "pick", role: "group", "aria-label": "Chapters in this file", tabindex: 0 }, ...found.chapters.map(tick));
    const both = found.pages && found.chapters.length > 1 && h("div", { class: "choices start", role: "group", "aria-label": "Choose by" },
      ...["chapters", "pages"].map((u) => pill(u === "pages" ? "By page" : "By chapter", u === unit, () => { unit = u; show(); })));
    step();
    return [both, h("label", {}, unit === "pages" ? "Pages" : "Chapters", input), note, list].filter(Boolean);
  }

  return {
    el,
    /** Another file was chosen, or null. */
    set(next) { [file, some, found] = [next, false, null]; box.chapters = box.pages = ""; show(); },
    ready: () => !some || chosen().size > 0,
    /** {} for all of it, else {pages} or {chapters} */
    get value() { return some ? { [unit]: box[unit] } : {}; },
  };
}
