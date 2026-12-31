/** What the queue shows, worked out from the API's answers. No DOM in here. */
import { ago, count } from "./format.js";

const ready = (item) => item.status_counts.audio_ready ?? 0;
const waiting = (item) => (item.status_counts.scraped ?? 0) + (item.status_counts.translated ?? 0);

export const percent = (item) => (item.sections ? (100 * ready(item)) / item.sections : 0);

/** The book being worked on: the first one that isn't paused and has chapters to do, if the worker is busy. */
export const current = (items, worker) =>
  (worker?.state === "working" ? items.find((i) => !i.paused && waiting(i)) : undefined);

export function note(item, isCurrent) {
  const state = item.paused ? "Paused" : isCurrent ? "Working on it" : waiting(item) || !item.sections ? "Waiting" : "Waiting for chapters";
  return item.sections ? `${state}, ${count(ready(item))} of ${count(item.sections)} ready` : `${state}, no chapters yet`;
}

/** What the worker is doing, in a sentence. "" when the server can't say. */
export function status(worker) {
  switch (worker?.state) {
    case "working": return "Translating and narrating now. Books are done from the top down.";
    case "idle": return "The worker is on, with nothing to do right now. Books are done from the top down.";
    case "paused": return worker.reason === "manual"
      ? "Paused: gaming mode is on. Books wait here until it’s off."
      : "Paused while the worker’s PC is busy with something else. It carries on by itself.";
    case "offline": return `The worker is off. It was last on ${ago(worker.last_seen_s)}. Books wait here until it’s back.`;
    case "unknown": return "The worker is off, or hasn’t started yet. Books wait here until it’s on.";
    default: return "";
  }
}

/** The ids up to the lower of the two books that swap places, in their new order. */
export function moved(items, index, by) {
  const ids = items.map((i) => i.work_id);
  [ids[index], ids[index + by]] = [ids[index + by], ids[index]];
  return ids.slice(0, Math.max(index, index + by) + 1);
}
