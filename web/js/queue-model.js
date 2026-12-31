/** What the queue shows, worked out from the API's answers. No DOM in here. */
import { ago, count } from "./format.js";
import { fetching } from "./shelf-model.js";

const ready = (item) => item.status_counts.audio_ready ?? 0;
const waiting = (item) => (item.status_counts.scraped ?? 0) + (item.status_counts.translated ?? 0);

export const percent = (item) => (item.sections ? (100 * ready(item)) / item.sections : 0);

/** The book being worked on: the first one that isn't paused and has chapters to do, if the worker is busy. */
export const current = (items, worker) =>
  (worker?.state === "working" ? items.find((i) => !i.paused && waiting(i)) : undefined);

/** Still has something to be made, or to be fetched before that. */
const busy = (item) => waiting(item) > 0 || (!item.sections && item.acquire_state !== "failed");

/** The queue in three parts, each in queue order: what there is to do, what has nothing to do, and what is paused. */
export const groups = (items) => ({
  todo: items.filter((i) => !i.paused && busy(i)),
  resting: items.filter((i) => !i.paused && !busy(i)),
  paused: items.filter((i) => i.paused),
});

export function note(item, isCurrent) {
  const isFile = item.kind?.startsWith("upload_");
  if (!item.sections) return item.paused ? "Paused, no chapters yet" : isFile || item.acquire_state === "failed" ? fetching(item) : "Waiting, no chapters yet";
  const state = isFile && ready(item) === item.sections ? "Finished"
    : item.paused ? "Paused"
    : isCurrent ? "Working on it"
    : waiting(item) ? "Waiting"
    : isFile ? "Some chapters failed" : "Waiting for new chapters";
  return `${state}, ${count(ready(item))} of ${count(item.sections)} ready`;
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

/** The items with one of them in another place. */
export function moved(items, from, to) {
  const next = [...items];
  next.splice(to, 0, ...next.splice(from, 1));
  return next;
}
