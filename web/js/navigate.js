import { wide } from "./wide.js";

/** Back goes to the screen before, or to the shelf when the app was opened right here. */
let steps = 0;

export const wentTo = () => { steps += 1; };

export function back() {
  if (steps > 0) { steps -= 2; history.back(); } // going back is a change of screen too, which adds one again
  else location.replace("#/shelf");
}

/** After something starts playing. On a wide window the player is already there. */
export function showPlayer() {
  if (!wide.matches) location.hash = "#/player";
}
