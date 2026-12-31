/** Going from sentence to sentence, with the times the text of a chapter comes with. */
import * as api from "../api.js";
import { player } from "./player.js";

const AGAIN_AFTER_S = 1.5; // into a sentence, "previous" starts it again; sooner, it goes to the one before
const NEAR_S = 0.05;       // a seek can land just before the sentence it was for

let known = { section: null, starts: Promise.resolve([]) };

/** When the sentences of the chapter in the player start. Empty if it was narrated without times. */
function starts() {
  const { section } = player;
  if (known.section === section) return known.starts;
  const mine = { section };
  mine.starts = api.sectionText(section.id).then(
    (found) => (found.timed ? found.paragraphs.flatMap((p) => p.sentences.map((s) => s.start_s)) : []),
    () => { if (known === mine) known = { section: null }; return []; }); // asked again next time
  known = mine;
  return mine.starts;
}

/** To the next (1) or previous (-1) sentence. Without sentence times, 15 seconds. */
export async function toSentence(direction) {
  const { section } = player;
  if (!section) return;
  const times = await starts();
  if (player.section !== section) return;
  if (!times.length) { player.skip(direction); return; }
  const now = player.position + NEAR_S;
  if (direction > 0) {
    const next = times.find((t) => t > now);
    if (next === undefined) player.move(1); else player.seek(next);
    return;
  }
  const here = times.findLastIndex((t) => t <= now);
  const back = now - times[here] > AGAIN_AFTER_S * player.speed ? here : here - 1;
  player.seek(times[Math.max(0, back)] ?? 0);
}
