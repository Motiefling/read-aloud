import { h } from "../dom.js";
import { iconButton } from "./buttons.js";

/** Open a panel from the bottom. Returns a function that closes it.
 *  A <dialog> keeps focus inside, closes on Escape and hands focus back by itself. */
export function sheet(title, ...content) {
  const close = () => dialog.close();
  const dialog = h("dialog", {
    class: "sheet", "aria-label": title,
    onclose: () => dialog.remove(),
    onclick: (e) => { if (e.target === dialog && e.clientY < dialog.getBoundingClientRect().top) close(); },
  }, h("header", {}, h("h2", {}, title), iconButton("close", "Close", close)), ...content);
  document.body.append(dialog);
  dialog.showModal();
  return close;
}

/** A sheet of choices: [{name, go, danger}]. */
export function menu(title, items) {
  const close = sheet(title, ...items.map(({ name, go, danger }) =>
    h("button", { class: danger ? "menu-item danger" : "menu-item", type: "button", onclick: () => { close(); go(); } }, name)));
  return close;
}
