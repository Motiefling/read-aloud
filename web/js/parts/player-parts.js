import { h } from "../dom.js";
import { timeLeft } from "../format.js";
import { player, SKIP_S } from "../player/player.js";
import { icon, skipIcon } from "./icons.js";

export const left = () => timeLeft(player.duration, player.position, player.speed);

export const skipButton = (direction, size, props) => h("button", {
  type: "button", "aria-label": `${direction < 0 ? "Back" : "Forward"} ${SKIP_S} seconds`, onclick: () => player.skip(direction), ...props,
}, skipIcon(direction * SKIP_S, size));

/** Play or pause, always showing which. `words` also puts the word on the button. */
export function playButton(signal, { size, words = false, ...props }) {
  const button = h("button", { type: "button", onclick: () => player.toggle(), ...props });
  const show = () => {
    const label = player.playing ? "Pause" : "Play";
    if (button.getAttribute("aria-label") === label) return;
    button.setAttribute("aria-label", label);
    button.replaceChildren(icon(player.playing ? "pause" : "play", size), words ? h("span", { class: "word" }, label) : "");
  };
  player.addEventListener("change", show, { signal });
  show();
  return button;
}

/** Run `show` now and on every change of the player until the screen is left. */
export function follow(signal, show, ...events) {
  for (const name of events) player.addEventListener(name, show, { signal });
  show();
}
