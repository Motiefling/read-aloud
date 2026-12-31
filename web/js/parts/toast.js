import { h } from "../dom.js";

const SHOWN_MS = 5000;
let current;

/** A short message about something that just happened. A tap puts it away, since it covers the top buttons.
 *  `action` is one thing to do about it: {name, go}. */
export function toast(message, action) {
  current?.remove();
  const el = h("div", { class: "toast", role: "status", onclick: () => el.remove() }, h("span", {}, message),
    action && h("button", { type: "button", onclick: () => action.go() }, action.name));
  current = el;
  document.getElementById("app").append(el);
  setTimeout(() => el.remove(), SHOWN_MS);
}
