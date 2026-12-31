import * as api from "../api.js";
import { h } from "../dom.js";
import { button } from "../parts/buttons.js";
import { loading, notice, problem } from "../parts/notice.js";
import { player } from "../player/player.js";
import { current } from "../shelf-model.js";

/** Runs `screen` once there is something in the player. After the app is reopened that is the last
 *  book played, waiting where it stopped. */
export function withPlayer(screen, tag = "main") {
  return ({ signal }) => {
    if (player.section) return screen(signal);
    const el = h(tag, { class: "screen" }, loading("Finding your place"));
    const load = async () => {
      try {
        const book = current(await api.shelf());
        if (book) await player.resume(book, { play: false, signal });
        if (signal.aborted) return;
        if (player.section) el.replaceWith(screen(signal));
        else el.replaceChildren(notice("Nothing to play yet", "Start a book from your shelf and it will show up here.",
          button("Go to your shelf", { main: true, href: "#/shelf" })));
      } catch (error) {
        if (!signal.aborted) el.replaceChildren(problem(error, load));
      }
    };
    load();
    return el;
  };
}
