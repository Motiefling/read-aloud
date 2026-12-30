import { h } from "../dom.js";
import { count } from "../format.js";
import { back } from "../navigate.js";
import { keepAwake } from "../parts/keep-awake.js";
import { follow, left, playButton, skipButton } from "../parts/player-parts.js";
import { player } from "../player/player.js";
import { withPlayer } from "./with-player.js";

/** Three buttons big enough to hit without looking. The screen stays on. */
export const driving = withPlayer((signal) => {
  const place = h("p", { class: "place" });
  const rest = h("p", {});
  follow(signal, () => {
    place.textContent = `Chapter ${count(player.number)}`;
    rest.textContent = player.problem ? "The audio didn’t load" : left();
  }, "change", "time");
  keepAwake(signal);
  return h("main", { class: "driving" },
    h("div", { class: "top" }, h("div", {}, place, rest), h("button", { class: "exit", type: "button", onclick: back }, "Exit")),
    playButton(signal, { size: 132, words: true, class: "big" }),
    h("div", { class: "skips" }, skipButton(-1, 88), skipButton(1, 88)));
});
