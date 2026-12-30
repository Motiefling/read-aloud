import { h } from "../dom.js";
import { count } from "../format.js";
import { player } from "../player/player.js";
import { follow, left, playButton } from "./player-parts.js";

/** What's in the player, above the tabs. Shows itself once there is something. */
export function miniPlayer(signal) {
  const title = h("span", { class: "title" });
  const place = h("span", { class: "place" });
  const bar = h("aside", { class: "mini", "aria-label": "Player" },
    h("a", { href: "#/player" }, title, place), playButton(signal, { size: 28, class: "icon-btn" }));
  follow(signal, () => {
    bar.hidden = !player.section;
    if (bar.hidden) return;
    title.textContent = player.title;
    place.textContent = `Chapter ${count(player.number)}, ${left()}`;
  }, "change", "time");
  return bar;
}
