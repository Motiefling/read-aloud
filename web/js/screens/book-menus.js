/** What the three dots offer, for a book and for a chapter. */
import { act } from "../actions.js";
import * as api from "../api.js";
import { isReady, numberOf, titleOf } from "../chapters.js";
import { h } from "../dom.js";
import { count } from "../format.js";
import { pill } from "../parts/buttons.js";
import { aheadSheet } from "../parts/ahead-sheet.js";
import { ask, menu, sheet } from "../parts/sheet.js";
import { tried } from "../shelf-model.js";
import { toast } from "../parts/toast.js";
import { voiceSheet } from "../parts/voice-sheet.js";
import { player } from "../player/player.js";

const goTo = (hash) => () => { location.hash = hash; };

const isFile = (b) => b.kind.startsWith("upload_");
const isTranslated = (b) => b.source_lang !== b.target_lang;

/** A novel none of whose chapters could be fetched, or a bookmark. */
const nothingYet = (b) => !isFile(b) && !b.sections && b.acquire_state === "failed";

/** A novel can always get new chapters; a file has something to choose while some of it isn't ready. */
const canChoose = (b) => (!isFile(b) && !nothingYet(b)) || b.status_counts.scraped > 0 || b.status_counts.translated > 0;

/** A book from a file starts out private. Whoever added it can change that. */
const sharing = (b, reload) => (b.visibility === "private"
  ? { name: "Share to the catalog", go: async () => { if (await act(api.setVisibility(b.work_id, "catalog"), "Everyone can see it now")) reload(); } }
  : { name: "Make it private", go: async () => { if (await act(api.setVisibility(b.work_id, "private"), "Only you can see it now")) reload(); } });

/** What is used most, in the menu and in the bar at the top of the page. */
function common(b, reload) {
  const id = b.work_id;
  const more = () => ask("Get more chapters", { label: "How many more", placeholder: "All of them", button: "Get chapters", numeric: true, optional: true },
    (text) => act(api.getMoreChapters(id, parseInt(text, 10) || null), "Getting more chapters. New ones show up here as they arrive."));
  return {
    notes: { name: "Notes", short: "Notes", icon: "note", go: goTo(`#/notes/${encodeURIComponent(id)}`) },
    tags: b.on_shelf && { name: "Tags", short: "Tags", icon: "tag", go: () => tagSheet(b) },
    voice: { name: "Voice", short: "Voice", icon: "voice", go: () => voiceSheet(b, reload) },
    words: { name: "Word fixes", short: "Fixes", icon: "edit", go: goTo(`#/words/${encodeURIComponent(id)}`) },
    more: nothingYet(b) ? b.on_shelf && { name: "Retry", short: "Retry", icon: "retry", go: () => retry(b, reload) } : !isFile(b) && { name: "Get more chapters", short: "Get more", icon: "fetch", go: more },
  };
}

async function retry(b, reload) {
  if (await act(api.tryAgain([b.work_id]), (answer) => toast(tried(answer)))) reload();
}

/** The four buttons in the bar. Word fixes takes the place of one this book doesn't have. */
export function quickActions(b, reload) {
  const { notes, tags, voice, more, words } = common(b, reload);
  return [notes, tags, voice, more, words].filter(Boolean).slice(0, 4);
}

export function bookMenu(b, reload) {
  const id = b.work_id;
  const { notes, tags, voice, words, more } = common(b, reload);
  menu(b.title, [
    notes, tags, voice, words, more,
    !isFile(b) && !nothingYet(b) && { name: "Check for new chapters", go: () => {
      toast("Checking for new chapters");
      act(api.hasNewChapters(id), (found) => (found ? toast("There are new chapters", { name: "Get them", go: more.go }) : toast("No new chapters yet")));
    } },
    canChoose(b) && { name: "Chapters ready ahead", go: () => aheadSheet(b, reload) },
    isFile(b) && b.added_by_me && sharing(b, reload),
    { name: "Rename book", go: () => ask("Rename book", { label: "Title", value: b.title, button: "Rename" },
      async (title) => { if (await act(api.renameBook(id, title), "Renamed")) reload(); }) },
    b.on_shelf
      ? { name: "Remove from shelf", danger: true, go: async () => {
        if (player.book?.work_id === id) player.close(); else player.dropUnsaved(id); // or its next save would put the book back
        if (await act(api.removeFromShelf(id))) {
          location.hash = "#/shelf";
          const undo = async () => { if (await act(api.addToShelf(id), "Back on your shelf")) location.hash = `#/book/${encodeURIComponent(id)}`; };
          setTimeout(() => toast("Removed. Your place is saved.", { name: "Undo", go: undo }));
        }
      } }
      : { name: "Add to shelf", go: async () => { if (await act(api.addToShelf(id), "Added to your shelf")) reload(); } },
  ].filter(Boolean));
}

/** Tags are the person's own. Tapping one takes effect at once. */
async function tagSheet(b) {
  const known = new Set(b.tags);
  api.shelf().then((books) => { books.flatMap((x) => x.tags).forEach((t) => known.add(t)); show(); }, () => {});
  const pills = h("div", { class: "choices start" });
  const input = h("input", { "aria-label": "New tag", placeholder: "New tag", maxlength: 40 });
  // Each change replaces all the tags, so they go one at a time, each starting from what the last one left.
  let last = Promise.resolve();
  const set = (change) => {
    last = last.then(() => act(api.setTags(b.work_id, change(b.tags)), (entry) => { b.tags = entry.tags; b.tags.forEach((t) => known.add(t)); })).then(show);
  };
  const toggle = (t) => set((tags) => (tags.includes(t) ? tags.filter((x) => x !== t) : [...tags, t]));
  const show = () => pills.replaceChildren(...[...known].sort((x, y) => x.localeCompare(y)).map((t) =>
    pill(t, b.tags.includes(t), () => toggle(t))));
  show();
  sheet("Tags", pills, h("form", {
    class: "add-tag",
    onsubmit: (e) => { e.preventDefault(); const tag = input.value; if (tag.trim()) set((tags) => [...tags, tag]); input.value = ""; },
  }, input, h("button", { class: "btn" }, "Add")));
}

/** `read` is the page's set of read chapter numbers; `changed(index?)` redraws the list. */
export function chapterMenu({ book: b, section, index, chapters, read, changed, play }) {
  const n = section.number;
  const id = b.work_id;
  const name = `Chapter ${count(numberOf(section))}`;
  const ready = isReady(section);
  const done = read.has(n);
  const setRead = async (on) => {
    if (await act(api.setRead(id, n, on))) { if (on) read.add(n); else read.delete(n); changed(); }
  };
  const readBefore = async () => {
    const before = chapters.at(index - 1) ?? await chapters.load(index - 1);
    if (await act(api.markReadThrough(id, before.ordinal), `Everything before chapter ${count(numberOf(section))} is marked as read`)) {
      (await api.me()).listened[id]?.forEach((x) => read.add(x));
      changed();
    }
  };
  menu(name, [
    ready && { name: "Play", go: play },
    n !== null && { name: done ? "Mark as unread" : "Mark as read", go: () => setRead(!done) },
    index > 0 && { name: "Mark everything before this as read", go: readBefore },
    { name: "Add a note", go: goTo(`#/notes/${encodeURIComponent(id)}${n === null ? "" : `/${n}`}`) },
    n !== null && { name: "Rename chapter", go: () => ask("Rename chapter", { label: "Title", value: titleOf(section), button: "Rename" },
      async (title) => { if (await act(api.renameChapter(id, n, title), "Renamed")) changed(index); }) },
    n !== null && ready && { name: "Narrate again", go: async () => { if (await act(api.narrateAgain(id, n), `${name} will be narrated again`)) changed(index); } },
    n !== null && (section.status === "error" || (ready && isTranslated(b))) && { name: ready ? "Translate and narrate again" : "Try this chapter again",
      go: async () => { if (await act(api.redo(id, n), `${name} will be ${isTranslated(b) ? "translated and narrated" : "narrated"} again`)) changed(index); } },
  ].filter(Boolean));
}
