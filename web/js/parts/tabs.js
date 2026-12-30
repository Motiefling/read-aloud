import { h } from "../dom.js";
import { icon } from "./icons.js";

export const TABS = { shelf: "Shelf", catalog: "Catalog", queue: "Queue", you: "You" };

export function tabs(current) {
  return h("nav", { class: "tabs", "aria-label": "Main" }, Object.entries(TABS).map(([id, name]) =>
    h("a", { href: `#/${id}`, "aria-current": id === current ? "page" : undefined }, icon(id), name)));
}
