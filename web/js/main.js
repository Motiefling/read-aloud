/** Picks the screen from the address: #/shelf, #/book/<id>, ... */
import { TABS, tabs } from "./parts/tabs.js";
import { shelf } from "./screens/shelf.js";
import { unbuilt } from "./screens/unbuilt.js";
import { apply } from "./theme.js";

const SCREENS = {
  shelf,
  catalog: unbuilt("The catalog"),
  queue: unbuilt("The queue"),
  you: unbuilt("This page"),
  add: unbuilt("Adding a book"),
  book: unbuilt("The book page"),
  player: unbuilt("The player"),
};

function route() {
  const [name, ...args] = location.hash.replace(/^#\/?/, "").split("/").map(decodeURIComponent);
  const screen = Object.hasOwn(SCREENS, name) ? name : "shelf";
  document.querySelector("dialog.sheet[open]")?.close();
  document.getElementById("app").replaceChildren(...[SCREENS[screen](...args), screen in TABS && tabs(screen)].filter(Boolean));
}

apply();
window.addEventListener("hashchange", route);
route();
