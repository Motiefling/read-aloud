import { s } from "../dom.js";

/** Line icons on a 24 grid. A path in SOLID is filled as well. */
const PATHS = {
  search: ["M17.5 11a6.5 6.5 0 1 1-13 0a6.5 6.5 0 0 1 13 0", "M16 16l4.5 4.5"],
  close: ["M6 6l12 12M18 6L6 18"],
  add: ["M12 5v14M5 12h14"],
  back: ["M15 5l-7 7 7 7"],
  forward: ["M9 5l7 7-7 7"],
  play: ["M7 4.5v15l12-7.5z"],
  pause: ["M8 5v14M16 5v14"],
  up: ["M5 15l7-7 7 7"],
  top: ["M5 18l7-7 7 7", "M5 6h14"],
  grip: ["M9 6h.01M15 6h.01M9 12h.01M15 12h.01M9 18h.01M15 18h.01"],
  down: ["M5 9l7 7 7-7"],
  check: ["M5 12.5l4.5 4.5L19 7.5"],
  more: ["M5 12h.01M12 12h.01M19 12h.01"],
  prev: ["M19 5.5v13L9 12z", "M5.5 5v14"],
  next: ["M5 5.5v13L15 12z", "M18.5 5v14"],
  lock: ["M12 3.5c3.6 4.3 6 7.4 6 10.6a6 6 0 0 1-12 0c0-3.2 2.4-6.3 6-10.6z"],
  driving: ["M20.5 12a8.5 8.5 0 1 1-17 0a8.5 8.5 0 0 1 17 0", "M14 12a2 2 0 1 1-4 0a2 2 0 0 1 4 0", "M3.8 11H10M14 11h6.2M12 14v6.5"],
  speed: ["M4 17a8.5 8.5 0 1 1 16 0", "M12 15l4-5"],
  sleep: ["M19.5 14.5A8 8 0 0 1 9.5 4.5a8 8 0 1 0 10 10z"],
  edit: ["M4.5 19.5l1-4.5L16 4.5l3.5 3.5L9 18.5z", "M13.5 7l3.5 3.5"],
  note: ["M5 4.5h14v10l-5 5H5z", "M19 14.5h-5v5", "M8.5 9h7"],
  tag: ["M4 4h7.5l8.5 8.5-7.5 7.5L4 11.5z", "M8.3 8.3h.01"],
  voice: ["M4 10v4M8 7v10M12 4v16M16 8v8M20 10.5v3"],
  fetch: ["M12 4v11M7 10.5l5 5 5-5", "M5 20h14"],
  retry: ["M19.5 12a7.5 7.5 0 1 1-2.2-5.3L19.5 9", "M19.5 4.5V9H15"],
  copy: ["M9 9h10.5v10.5H9z", "M15 9V4.5H4.5V15H9"],
  external: ["M13.5 4.5h6v6", "M19.5 4.5l-9 9", "M16.5 14v5.5h-12v-12H10"],
  text: ["M4 6h16M4 10.7h16M4 15.4h16M4 20h9"],
  page: ["M6 3.5h8l4.5 4.5v12.5H6z", "M14 3.5V8h4.5"],
  chapters: ["M9 6h11M9 12h11M9 18h11M4 6h.5M4 12h.5M4 18h.5"],
  shelf: ["M5 4v16M9.5 4v16M14 4.5l4.5 15"],
  catalog: ["M4 4h6v6H4zM14 4h6v6h-6zM4 14h6v6H4zM14 14h6v6h-6z"],
  queue: ["M20.5 12a8.5 8.5 0 1 1-17 0a8.5 8.5 0 0 1 17 0", "M12 7v5l3.5 2"],
  you: ["M16 8a4 4 0 1 1-8 0a4 4 0 0 1 8 0", "M4.5 20c1-4 4-5.5 7.5-5.5s6.5 1.5 7.5 5.5"],
};
const SOLID = new Set(["play", "prev", "next"]);
const THICK = { pause: 4, more: 3.5, grip: 3.2 };

/** Always hidden from screen readers: the button around it carries the words. */
export function icon(name, size = 24) {
  return s("svg", {
    width: size, height: size, viewBox: "0 0 24 24", "aria-hidden": "true",
    fill: "none", stroke: "currentColor", "stroke-width": THICK[name] ?? 2, "stroke-linecap": "round", "stroke-linejoin": "round",
  }, PATHS[name].map((d) => s("path", { d, fill: SOLID.has(name) ? "currentColor" : "none" })));
}

/** The skip buttons say how far they skip. */
export function skipIcon(seconds, size) {
  const [arc, arrow] = seconds < 0
    ? ["M12 4.5a8 8 0 1 1-8 8", "M12 1.5l-3.5 3 3.5 3"] : ["M12 4.5a8 8 0 1 0 8 8", "M12 1.5l3.5 3-3.5 3"];
  return s("svg", {
    width: size, height: size, viewBox: "0 0 24 24", "aria-hidden": "true",
    fill: "none", stroke: "currentColor", "stroke-width": 1.7, "stroke-linecap": "round", "stroke-linejoin": "round",
  }, s("path", { d: arc }), s("path", { d: arrow }),
    s("text", { x: 12, y: 15.3, "text-anchor": "middle", "font-size": 7.5, "font-weight": 700, fill: "currentColor", stroke: "none" },
      String(Math.abs(seconds))));
}
