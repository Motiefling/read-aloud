/** Moves a row of a list to another place by dragging its handle, with a finger or a mouse. Near the top or bottom
 *  the screen scrolls along. Only the handle is held, so touching the rest of the row still scrolls the page. */
import { h } from "../dom.js";
import { icon } from "./icons.js";

const EDGE = 90;      // px from the edge of the screen where it starts to scroll
const FASTEST = 18;   // px per frame, right at the edge

/** `start()` when a drag begins; `end(to)` with the new place, or undefined when it was let go where it was or cancelled.
 *  Hidden from screen readers and the keyboard: the buttons beside it do the same. */
export function dragHandle({ start, end }) {
  const el = h("span", { class: "drag-handle", "aria-hidden": "true" }, icon("grip", 25));
  el.addEventListener("contextmenu", (e) => e.preventDefault());         // a long press is how many people start
  el.addEventListener("pointerdown", (e) => {
    if (e.isPrimary && e.button === 0) { e.preventDefault(); drag(el, e, start, end); }
  });
  return el;
}

function drag(handle, down, start, end) {
  const row = handle.closest("li");
  const list = row.parentElement;
  const screen = row.closest(".screen");
  const rows = [...list.children];
  const from = rows.indexOf(row);
  const places = rows.map((r) => ({ top: r.offsetTop, height: r.offsetHeight }));
  const own = places[from];
  const last = places.at(-1);
  const step = own.height + (parseFloat(getComputedStyle(list).rowGap) || 0);
  const scrolled = screen.scrollTop;
  let y = down.clientY;
  let to = from;
  let frame;

  function place() {
    // Kept inside the list, or the row would make the page longer the further it is dragged.
    const wanted = y - down.clientY + screen.scrollTop - scrolled;
    const by = Math.max(places[0].top - own.top, Math.min(last.top + last.height - own.top - own.height, wanted));
    row.style.transform = `translateY(${by}px)`;
    const passed = (p, i) => (i < from ? own.top + by < p.top + p.height / 2 : own.top + own.height + by > p.top + p.height / 2);
    to = from;
    places.forEach((p, i) => {
      if (i === from) return;
      const out = passed(p, i);
      if (out) to += i < from ? -1 : 1;
      rows[i].style.transform = out ? `translateY(${i < from ? step : -step}px)` : "";
    });
  }

  function follow() {
    if (!row.isConnected) return finish(false);
    const box = screen.getBoundingClientRect();
    const near = y < box.top + EDGE ? y - box.top - EDGE : y > box.bottom - EDGE ? y - box.bottom + EDGE : 0;
    screen.scrollTop += Math.sign(near) * Math.ceil(FASTEST * Math.min(1, Math.abs(near) / EDGE));
    place();
    frame = requestAnimationFrame(follow);
  }

  function finish(dropped) {
    cancelAnimationFrame(frame);
    listening.abort();
    list.classList.remove("dragging");
    row.classList.remove("dragged");
    for (const r of rows) r.style.transform = "";
    end(dropped && to !== from ? to : undefined);
  }

  const listening = new AbortController();
  const on = (target, type, go) => target.addEventListener(type, go, { signal: listening.signal });
  const mine = (go) => (e) => { if (e.pointerId === down.pointerId) go(e); };
  handle.setPointerCapture(down.pointerId);
  on(handle, "pointermove", mine((e) => { y = e.clientY; }));
  on(handle, "pointerup", mine((e) => { y = e.clientY; place(); finish(true); }));
  on(handle, "pointercancel", mine(() => finish(false)));
  on(document, "keydown", (e) => { if (e.key === "Escape") finish(false); });
  list.classList.add("dragging");
  row.classList.add("dragged");
  start();
  follow();
}
