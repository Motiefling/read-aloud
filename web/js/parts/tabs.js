import { h } from "../dom.js";
import { icon } from "./icons.js";

export const TABS = { shelf: "Shelf", catalog: "Catalog", queue: "Queue", you: "You" };

export function tabs(current) {
  return h("nav", { class: current in TABS ? "tabs" : "tabs wide-only", "aria-label": "Main" }, h("span", { class: "brand" }, "Read-aloud"), Object.entries(TABS).map(([id, name]) =>
    h("a", { href: `#/${id}`, "aria-current": id === current ? "page" : undefined }, icon(id), name)));
}
