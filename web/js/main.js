/** Picks the screen from the address: #/shelf, #/book/<id>, ... */
import { listenForKeys } from "./keys.js";
import { wentTo } from "./navigate.js";
import { dock } from "./parts/dock.js";
import { miniPlayer } from "./parts/mini-player.js";
import { TABS, tabs } from "./parts/tabs.js";
import { toast } from "./parts/toast.js";
import { connect } from "./player/media-session.js";
import { player } from "./player/player.js";
import { book } from "./screens/book.js";
import { catalog } from "./screens/catalog.js";
import { driving } from "./screens/driving.js";
import { notes } from "./screens/notes.js";
import { playerScreen } from "./screens/player.js";
import { queue } from "./screens/queue.js";
import { read } from "./screens/read.js";
import { shelf } from "./screens/shelf.js";
import { words } from "./screens/words.js";
import { you } from "./screens/you.js";
import { apply } from "./theme.js";
import { wide } from "./wide.js";

const SCREENS = {
  shelf,
  book,
  player: playerScreen,
  driving,
  catalog,
  queue,
  you,
  notes,
  words,
  read,
};
const WITH_MINI = new Set(["catalog", "queue", "you", "book"]); // the shelf has its own Resume
const FULL = new Set(["player", "driving"]); // these fill the window

const app = document.getElementById("app");
const beside = dock();

let leave = new AbortController();

/** A screen gets {args, signal}: the rest of the address, and a signal that fires when it is left. */
function route() {
  leave.abort();
  leave = new AbortController();
  const { signal } = leave;
  const [name, ...args] = location.hash.replace(/^#\/?/, "").split("/").map(decodeURIComponent);
  if (name === "player" && wide.matches) { location.replace("#/shelf"); return; } // it is beside the shelf
  const screen = Object.hasOwn(SCREENS, name) ? name : "shelf";
  document.querySelector("dialog.sheet[open]")?.close();
  for (const el of [...app.children]) if (el !== beside) el.remove(); // the player beside the screens stays as it is
  beside.hidden = FULL.has(screen);
  beside.before(...[
    SCREENS[screen]({ args, signal }), WITH_MINI.has(screen) && miniPlayer(signal), !FULL.has(screen) && tabs(screen),
  ].filter(Boolean));
}

apply();
connect(player);
listenForKeys();
player.addEventListener("message", (e) => toast(e.detail));
wide.addEventListener("change", () => { if (location.hash === "#/player") route(); });
app.append(beside);
window.addEventListener("hashchange", () => { wentTo(); route(); });
route();
