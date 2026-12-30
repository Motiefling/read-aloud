/** Covers the screen so water drops, and pockets, can't press anything. Only a slide all the way opens it.
 *  Not a range input: a drop on the far end of one of those would count as a slide. */
import { h } from "../dom.js";
import { count } from "../format.js";
import { player } from "../player/player.js";
import { icon } from "./icons.js";
import { follow, left } from "./player-parts.js";
import { keepAwake } from "./keep-awake.js";

const FAR_ENOUGH = 0.9;

export function waterLock() {
  const done = new AbortController();
  const { signal } = done;
  const title = h("p", { class: "title" });
  const place = h("p", { class: "place" });
  const knob = h("button", { class: "knob", type: "button", "aria-label": "Unlock: slide to the end, or press the right arrow key" }, icon("lock", 28));
  const track = h("div", { class: "track" }, knob);
  const cover = h("dialog", { class: "water-lock", "aria-label": "Water lock", oncancel: (e) => e.preventDefault() },
    h("div", {}, icon("lock", 44), title, place), h("div", { class: "slide" }, h("p", {}, "Slide all the way to unlock"), track));

  let drag = null;
  let fullscreen = false;
  const travel = () => track.clientWidth - knob.offsetWidth - 2 * knob.offsetLeft;
  const place_ = (x) => { knob.style.transform = `translateX(${x}px)`; };
  const letGo = () => { drag = null; place_(0); };
  const open = () => {
    done.abort();
    cover.remove();
    if (fullscreen && document.fullscreenElement) document.exitFullscreen().catch(() => {});
    if (history.state?.locked) history.back();
  };

  knob.addEventListener("pointerdown", (e) => {
    if (drag) return; // a second finger, or a drop
    drag = { pointer: e.pointerId, from: e.clientX, x: 0 };
    knob.setPointerCapture(e.pointerId);
  });
  knob.addEventListener("pointermove", (e) => {
    if (drag?.pointer !== e.pointerId) return;
    drag.x = Math.min(Math.max(0, e.clientX - drag.from), travel());
    place_(drag.x);
  });
  knob.addEventListener("pointerup", (e) => {
    if (drag?.pointer !== e.pointerId) return;
    if (travel() > 0 && drag.x >= travel() * FAR_ENOUGH) open(); else letGo();
  });
  knob.addEventListener("pointercancel", letGo);
  let steps = 0;
  knob.addEventListener("keydown", (e) => {
    if (e.key !== "ArrowRight") return;
    steps += 1;
    place_(travel() * Math.min(1, steps / 5));
    if (steps >= 5) open();
  });
  for (const type of ["touchstart", "touchmove", "contextmenu"]) {
    cover.addEventListener(type, (e) => e.preventDefault(), { passive: false });
  }

  // The phone's back gesture must not open it either.
  history.pushState({ locked: true }, "");
  window.addEventListener("popstate", () => history.pushState({ locked: true }, ""), { signal });

  follow(signal, () => {
    title.textContent = player.title;
    place.textContent = `Chapter ${count(player.number)}, ${left()}`;
  }, "change", "time");
  keepAwake(signal);
  document.body.append(cover);
  cover.showModal();
  document.documentElement.requestFullscreen?.({ navigationUI: "hide" }).then(() => { fullscreen = true; }, () => {});
}
