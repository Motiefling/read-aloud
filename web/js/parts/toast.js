import { h } from "../dom.js";

const SHOWN_MS = 5000;
let current;

/** A short message about something that just happened, with Undo when it can be taken back. */
export function toast(message, undo) {
  current?.remove();
  const el = h("div", { class: "toast", role: "status" }, h("span", {}, message),
    undo && h("button", { type: "button", onclick: () => { el.remove(); undo(); } }, "Undo"));
  current = el;
  document.getElementById("app").append(el);
  setTimeout(() => el.remove(), SHOWN_MS);
}
