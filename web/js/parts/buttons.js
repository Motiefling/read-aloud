import { h } from "../dom.js";
import { icon } from "./icons.js";

/** `main` is for the one thing a screen is for. A `href` makes it a link that looks the same. */
export function button(label, { main = false, icon: name, href, onclick } = {}) {
  const props = { class: main ? "btn main" : "btn", href, onclick, type: href ? undefined : "button" };
  return h(href ? "a" : "button", props, name && icon(name, 22), label);
}

export function iconButton(name, label, onclick, props = {}) {
  return h("button", { class: "icon-btn", type: "button", "aria-label": label, onclick, ...props }, icon(name, 25));
}

export function pill(label, on, onclick) {
  return h("button", { class: "pill", type: "button", "aria-pressed": String(on), onclick }, label);
}
