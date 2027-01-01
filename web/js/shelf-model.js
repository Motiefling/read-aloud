/** What the shelf shows, worked out from the API's answers. No DOM in here. */
import { count, speed, timeLeft } from "./format.js";

const STATES = {
  All: () => true,
  "In progress": (b) => Boolean(b.progress),
  Ready: (b) => made(b) > 0 && ready(b) === made(b),
};

/** Catalog tags first, then the person's own. */
export const allTags = (b) => [...new Set([...(b.catalog_tags ?? []), ...(b.tags ?? [])])];
const ready = (b) => b.status_counts.audio_ready ?? 0;
/** The chapters that are made, or going to be: all but those skipped at the start. */
export const made = (b) => b.sections - (b.status_counts.pending ?? 0);
/** A bookmark nobody gave a title goes by its address. */
export const bookmarkTitle = (b) => (b.title && b.title !== "Untitled Novel" ? b.title : b.bookmark.url.replace(/^https?:\/\/(www\.)?|\/$/g, ""));

/** How a retry went, in a sentence. */
export function tried({ queued, unsupported }) {
  const [yes, no] = [queued.length, unsupported.length];
  const added = yes === 1 ? "1 book is in the queue now" : `${count(yes)} books are in the queue now`;
  if (!no) return yes ? added : "Nothing to retry";
  const not = no === 1 ? "1 site still isn’t supported" : `${count(no)} are on sites that still aren’t supported`;
  return yes ? `${added}. ${not}.` : no === 1 ? "This site still isn’t supported" : "These sites still aren’t supported";
}

/** What a book without any chapters yet says. */
export function fetching(b) {
  if (b.bookmark) return b.bookmark.supported ? `Bookmark. ${b.bookmark.site} is supported now` : `Bookmark. ${b.bookmark.site} isn’t supported yet`;
  const failed = b.acquire_state === "failed";
  if (!b.kind?.startsWith("upload_")) return failed ? "Couldn’t get the chapters" : b.problem ? "Waiting, the site is busy" : "Getting chapters";
  if (failed) return "Couldn’t read this scan";
  return b.reading?.of ? `Reading the scan: page ${count(b.reading.done + 1)} of ${count(b.reading.of)}` : "Reading the scan";
}
const heard = (b) => b.progress?.updated_at ?? "";

/** Most recently played first, then the newest additions. */
export const inOrder = (books) =>
  [...books].sort((a, b) => heard(b).localeCompare(heard(a)) || b.added_at.localeCompare(a.added_at));

/** The book the big Resume button is for. */
export const current = (books) => inOrder(books).find((b) => b.progress);

/** Filter buttons: the states, then every tag in use. A tag named like a state gets no second button. */
export function filters(books) {
  const tags = new Set(books.flatMap(allTags));
  return [...Object.keys(STATES), ...[...tags].filter((t) => !Object.hasOwn(STATES, t)).sort((a, b) => a.localeCompare(b))];
}

export function matches(book, words, filter) {
  const text = [book.title, book.original_title ?? "", book.bookmark?.url ?? "", ...allTags(book)].join(" ").toLowerCase();
  const inFilter = Object.hasOwn(STATES, filter) ? STATES[filter](book) : allTags(book).includes(filter);
  return inFilter && text.includes(words.trim().toLowerCase());
}

/** The books whose line can still change by itself: chapters are on their way, or being narrated. */
export const unfinished = (books) => books.filter((b) => (made(b) ? ready(b) < made(b) : b.acquire_state !== "failed"));

/** The line in the catalog. */
export const size = (b) => (b.sections ? `${count(b.sections)} ${b.sections === 1 ? "chapter" : "chapters"}` : fetching(b));

/** The line under a small cover. */
export function note(b) {
  if (!made(b)) return fetching(b);
  if (b.progress) return whereIn(b);
  if (ready(b) < made(b)) return `${count(ready(b))} of ${count(made(b))} ready`;
  return b.sections === 1 ? "Not started" : `${count(b.sections)}, not started`;
}

/** "Chapter 430 of 500": the chapter somebody is on and the last one there is, by the numbers in the chapter list. Never
 *  how many were heard, or are ready. */
function whereIn({ progress, last_number: last, sections }, chapter = "Chapter") {
  const number = progress.shown_number ?? progress.number;
  if (sections === 1 || !number) return "Started";
  return `${chapter} ${count(number)}${number <= last ? ` of ${count(last)}` : ""}`;
}

/** The line under the title on the book page. */
export function summary(b) {
  if (!b.sections) return b.problem || fetching(b); // why its site doesn't give it
  const lines = [b.progress ? whereIn(b, "You’re on chapter") : size(b)];
  if (ready(b) < made(b)) lines.push(`${count(ready(b))} ${ready(b) === 1 ? "chapter" : "chapters"} ready to play`);
  if (b.problem) lines.push(b.problem.replace(/\.$/, "")); // it has some chapters, and its site doesn't give the next
  if (b.visibility === "private") lines.push("Only you can see this");
  return `${lines.join(". ")}.`;
}

/** The lines beside the big cover. `section` arrives later, or never: the book still shows. */
export function place(b, section) {
  const { position_s: at, speed: rate } = b.progress;
  const duration = section?.render?.duration_s;
  return [
    whereIn(b),
    duration ? `${timeLeft(duration, at, rate)} at ${speed(rate)}` : "",
  ];
}
