/** A book's chapters as one long scroll. Every row has the same height, so any row's place is known
 *  without drawing the ones before it; only the rows near the screen exist. */
import { h } from "../dom.js";

const ROW = 58;   // px, the same as --row in parts.css
const SPARE = 10; // rows drawn above and below what is visible
const SETTLE_MS = 80; // don't fetch what is only flying past

/** `fill(section, index)` gives a row's contents. Rows without a section yet stay empty until it arrives. */
export function chapterList(chapters, fill, onProblem) {
  const rows = new Map(); // index -> {el, section}
  const space = h("div", { class: "space", role: "list" });
  const el = h("div", { class: "chapters", onscroll: () => { draw(); settle(); } }, space);
  let timer;

  const visible = () => {
    const first = Math.floor(el.scrollTop / ROW);
    return [Math.max(0, first - SPARE), Math.min(chapters.total, first + Math.ceil(el.clientHeight / ROW) + SPARE)];
  };

  function draw() {
    space.style.height = `${chapters.total * ROW}px`;
    const [from, to] = visible();
    for (const [index, row] of rows) if (index < from || index >= to) { row.el.remove(); rows.delete(index); }
    let above = null;
    for (let index = from; index < to; index++) {
      const section = chapters.at(index);
      let row = rows.get(index);
      if (!row) {
        row = { el: h("div", { class: "chapter", role: "listitem", "aria-posinset": index + 1, "aria-setsize": chapters.total }) };
        row.el.style.top = `${index * ROW}px`;
        rows.set(index, row);
        if (above) above.after(row.el); else space.prepend(row.el); // in reading order, for Tab and screen readers
      }
      above = row.el;
      if (section && row.section !== section) { row.section = section; row.el.replaceChildren(...fill(section, index, row.el)); }
    }
  }

  function settle() {
    clearTimeout(timer);
    timer = setTimeout(load, SETTLE_MS);
  }

  async function load() {
    const [from, to] = visible();
    try {
      await Promise.all([chapters.load(from), chapters.load(Math.max(from, to - 1))]);
      draw();
    } catch (error) {
      onProblem(error);
    }
  }

  return {
    el,
    /** The chapters changed on the server: fetch the ones on screen again. */
    async update() {
      const [from, to] = visible();
      await chapters.refresh([from, to - 1]);
      this.refresh();
    },
    /** Put this chapter at the top, or one row down so the one before it shows. */
    async show(index, { before = false } = {}) {
      draw();
      el.scrollTop = Math.max(0, index - (before ? 1 : 0)) * ROW;
      draw();
      await load();
    },
    /** Something about the rows changed: fill them again, keeping the place and the focus. */
    refresh() {
      const focused = document.activeElement;
      const row = [...rows].find(([, r]) => r.el.contains(focused));
      const which = row && [...row[1].el.querySelectorAll("button")].indexOf(focused);
      for (const r of rows.values()) { r.section = undefined; r.el.setAttribute("aria-setsize", chapters.total); }
      draw();
      if (row) rows.get(row[0])?.el.querySelectorAll("button")[which]?.focus({ preventScroll: true });
      settle();
    },
  };
}
