/** The player beside every screen, on a wide window. It outlives the screens, so changing them
 *  doesn't disturb it. On a narrow window it is empty: nothing is loaded for a player nobody sees. */
import { h } from "../dom.js";
import { player } from "../player/player.js";
import { playerView } from "../screens/player.js";
import { withPlayer } from "../screens/with-player.js";
import { wide } from "../wide.js";
import { notice } from "./notice.js";

export function dock() {
  const el = h("aside", { class: "dock", "aria-label": "Player" });
  let view = new AbortController();
  let shown; // "player", "empty", or undefined on a narrow window

  /** The first time, the last book played is waiting where it stopped. After that it follows the player. */
  function show(first = false) {
    const now = !wide.matches ? undefined : player.section ? "player" : "empty";
    if (now === shown && !first) return;
    view.abort();
    view = new AbortController();
    const { signal } = view;
    shown = now;
    if (now === "player") el.replaceChildren(playerView(signal, "div"));
    else if (now && first) el.replaceChildren(withPlayer((s) => playerView(s, "div"), "div")({ signal }));
    else if (now) el.replaceChildren(notice("Nothing is playing", "Start a book and it will show up here."));
    else el.replaceChildren();
  }

  player.addEventListener("change", () => show());
  wide.addEventListener("change", () => show(!player.section));
  show(true);
  return el;
}
