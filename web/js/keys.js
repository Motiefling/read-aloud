/** Keys that work on every screen while a book is in the player. The same ones as in Port's PDF Reader. */
import { player, SPEED } from "./player/player.js";
import { toSentence } from "./player/sentences.js";

const KEYS = {
  " ": (e) => { if (!e.repeat) player.toggle(); },
  ArrowLeft: () => toSentence(-1),
  ArrowRight: () => toSentence(1),
  "[": () => player.setSpeed(player.speed - SPEED.step),
  "]": () => player.setSpeed(player.speed + SPEED.step),
};
const TYPING = "input, textarea, select, [contenteditable]";
const PRESSED_BY_SPACE = "button, a, summary, [role=button]";

export function listenForKeys() {
  document.addEventListener("keydown", (e) => {
    const go = Object.hasOwn(KEYS, e.key) && KEYS[e.key];
    if (!go || !player.section || e.defaultPrevented || e.ctrlKey || e.metaKey || e.altKey && e.key.startsWith("Arrow")) return;
    if (e.target.closest(TYPING) || document.querySelector("dialog[open]") || (e.key === " " && e.target.closest(PRESSED_BY_SPACE))) return;
    e.preventDefault(); // or Space would scroll the page
    go(e);
  });
}
