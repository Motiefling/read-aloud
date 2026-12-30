/** Picks the screen from the address: #/shelf, #/book/<id>, ... */
import { wentTo } from "./navigate.js";
import { miniPlayer } from "./parts/mini-player.js";
import { TABS, tabs } from "./parts/tabs.js";
import { toast } from "./parts/toast.js";
import { connect } from "./player/media-session.js";
import { player } from "./player/player.js";
import { book } from "./screens/book.js";
import { catalog } from "./screens/catalog.js";
import { driving } from "./screens/driving.js";
import { playerScreen } from "./screens/player.js";
import { queue } from "./screens/queue.js";
import { shelf } from "./screens/shelf.js";
import { unbuilt } from "./screens/unbuilt.js";
import { apply } from "./theme.js";

const SCREENS = {
  shelf,
  book,
  player: playerScreen,
  driving,
  catalog,
  queue,
  you: unbuilt("This page"),
  notes: unbuilt("The notes page"),
  words: unbuilt("The word fixes page"),
  read: unbuilt("Read along"),
};
const WITH_MINI = new Set(["catalog", "queue", "you", "book"]); // the shelf has its own Resume

let leave = new AbortController();

/** A screen gets {args, signal}: the rest of the address, and a signal that fires when it is left. */
function route() {
  leave.abort();
  leave = new AbortController();
  const { signal } = leave;
  const [name, ...args] = location.hash.replace(/^#\/?/, "").split("/").map(decodeURIComponent);
  const screen = Object.hasOwn(SCREENS, name) ? name : "shelf";
  document.querySelector("dialog.sheet[open]")?.close();
  document.getElementById("app").replaceChildren(...[
    SCREENS[screen]({ args, signal }), WITH_MINI.has(screen) && miniPlayer(signal), screen in TABS && tabs(screen),
  ].filter(Boolean));
}

apply();
connect(player);
player.addEventListener("message", (e) => toast(e.detail));
window.addEventListener("hashchange", () => { wentTo(); route(); });
route();
