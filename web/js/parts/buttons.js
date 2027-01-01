import { h } from "../dom.js";
import { icon } from "./icons.js";

/** For a link to another website: opens beside the app, and doesn't tell the site where it was opened from. */
export const OUTSIDE = { target: "_blank", rel: "noopener noreferrer" };

/** `main` is for the one thing a screen is for. A `href` makes it a link that looks the same. */
export function button(label, { main = false, icon: name, href, outside = false, onclick } = {}) {
  const props = { class: main ? "btn main" : "btn", href, onclick, ...(outside && OUTSIDE), type: href ? undefined : "button" };
  return h(href ? "a" : "button", props, name && icon(name, 22), label);
}

export function iconButton(name, label, onclick, props = {}) {
  return h("button", { class: "icon-btn", type: "button", "aria-label": label, onclick, ...props }, icon(name, 25));
}

/** An icon with its word under it. `name` says it in full for screen readers. */
export function toolButton({ icon: picture, short, name, go }) {
  return h("button", { class: "tool", type: "button", "aria-label": name, onclick: go }, icon(picture, 23), h("span", {}, short));
}

export function pill(label, on, onclick) {
  return h("button", { class: "pill", type: "button", "aria-pressed": String(on), onclick }, label);
}
