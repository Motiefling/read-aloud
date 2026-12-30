import { s } from "../dom.js";

/** Line icons on a 24 grid. A path in SOLID is filled as well. */
const PATHS = {
  search: ["M17.5 11a6.5 6.5 0 1 1-13 0a6.5 6.5 0 0 1 13 0", "M16 16l4.5 4.5"],
  close: ["M6 6l12 12M18 6L6 18"],
  add: ["M12 5v14M5 12h14"],
  back: ["M15 5l-7 7 7 7"],
  play: ["M7 4.5v15l12-7.5z"],
  shelf: ["M5 4v16M9.5 4v16M14 4.5l4.5 15"],
  catalog: ["M4 4h6v6H4zM14 4h6v6h-6zM4 14h6v6H4zM14 14h6v6h-6z"],
  queue: ["M20.5 12a8.5 8.5 0 1 1-17 0a8.5 8.5 0 0 1 17 0", "M12 7v5l3.5 2"],
  you: ["M16 8a4 4 0 1 1-8 0a4 4 0 0 1 8 0", "M4.5 20c1-4 4-5.5 7.5-5.5s6.5 1.5 7.5 5.5"],
};
const SOLID = new Set(["play"]);

/** Always hidden from screen readers: the button around it carries the words. */
export function icon(name, size = 24) {
  return s("svg", {
    width: size, height: size, viewBox: "0 0 24 24", "aria-hidden": "true",
    fill: "none", stroke: "currentColor", "stroke-width": 2, "stroke-linecap": "round", "stroke-linejoin": "round",
  }, PATHS[name].map((d) => s("path", { d, fill: SOLID.has(name) ? "currentColor" : "none" })));
}
