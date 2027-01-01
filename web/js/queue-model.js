/** What the queue shows, worked out from the API's answers. No DOM in here. */
import { ago, count } from "./format.js";
import { fetching, made } from "./shelf-model.js";

const ready = (item) => item.status_counts.audio_ready ?? 0;
const waiting = (item) => (item.status_counts.fetching ?? 0) + (item.status_counts.scraped ?? 0) + (item.status_counts.translated ?? 0);

/** The caller has a few chapters at a time made, not the whole book. */
const someAhead = (item) => Boolean(item.ahead?.keep) && !item.ahead.paused;

/** Of the chapters wanted now, or of the whole book. */
export const percent = (item) => {
  const [done, all] = someAhead(item) ? [item.ahead.ready, item.ahead.ready + item.to_do] : [ready(item), made(item)];
  return all ? (100 * done) / all : 0;
};

/** The book being worked on, if the worker is busy. Somebody's next chapters go before the rest of whole books. */
export const current = (items, worker) =>
  (worker?.state === "working" ? items.find((i) => i.soon) ?? items.find((i) => i.to_do) : undefined);

/** Paused by the caller. It can still be made for somebody else. */
export const stopped = (item) => item.paused || Boolean(item.ahead?.paused);

/** Pausing does nothing to what is made for others. */
export const canPause = (item) => stopped(item) || !item.for_others;

/** How many more the caller can get now, before they have listened to those that are ready. 0: no such thing. */
export const more = (item) => (someAhead(item) && !item.to_do && waiting(item) ? item.ahead.keep : 0);

/** Still has something to be made, or to be fetched before that. */
const busy = (item) => item.to_do > 0 || (!made(item) && item.acquire_state !== "failed");

/** The queue in three parts, each in queue order: what there is to do, what has nothing to do, and what is paused. */
export function groups(items) {
  const found = { todo: [], resting: [], paused: [] };
  for (const i of items) found[i.paused ? "paused" : busy(i) ? "todo" : stopped(i) ? "paused" : "resting"].push(i);
  return found;
}

export function note(item, isCurrent) {
  const isFile = item.kind?.startsWith("upload_");
  if (!made(item)) return item.paused ? "Paused, no chapters yet" : isFile || item.acquire_state === "failed" ? fetching(item) : item.problem ? "Waiting, the site is busy" : "Waiting, no chapters yet";
  const inAll = `${count(ready(item))} of ${count(made(item))} ready`;
  if (isFile && ready(item) === made(item)) return `Finished, ${inAll}`;
  if (item.paused || (stopped(item) && !item.to_do)) return `Paused, ${inAll}`;
  if (item.to_do) {
    const state = `${isCurrent ? "Working on it" : "Waiting"}${item.for_others ? " for another listener" : ""}`;
    return someAhead(item) ? `${state}, ${count(item.to_do)} to make, ${count(item.ahead.ready)} ready ahead` : `${state}, ${inAll}`;
  }
  if (waiting(item)) return item.ahead?.ready ? `${count(item.ahead.ready)} ready ahead of you` : `Nothing to do, ${inAll}`;
  return `${isFile ? "Some chapters failed" : "Waiting for new chapters"}, ${inAll}`;
}

/** What the worker is doing, in a sentence. "" when the server can't say. */
export function status(worker) {
  switch (worker?.state) {
    case "working": return "Translating and narrating now. Next chapters come first, then whole books, from the top down.";
    case "idle": return "The worker is on, with nothing to do right now. Next chapters come first, then whole books, from the top down.";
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
