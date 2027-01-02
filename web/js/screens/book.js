import * as api from "../api.js";
import { Chapters, isNumbered, isReady, nameOf, numberOf, titleOf } from "../chapters.js";
import { h } from "../dom.js";
import { count, minutes } from "../format.js";
import { back, showPlayer } from "../navigate.js";
import { button, iconButton, OUTSIDE, toolButton } from "../parts/buttons.js";
import { chapterList } from "../parts/chapter-list.js";
import { cover } from "../parts/cover.js";
import { picking, removeChapters, removedLines } from "../parts/removed.js";
import { getSkipped, skippedLine } from "../parts/skipped.js";
import { icon } from "../parts/icons.js";
import { loading, problem } from "../parts/notice.js";
import { toast } from "../parts/toast.js";
import { explain } from "../actions.js";
import { originalOf } from "../links.js";
import { player, SPEED } from "../player/player.js";
import { summary } from "../shelf-model.js";
import { wide } from "../wide.js";
import { bookMenu, chapterMenu, quickActions } from "./book-menus.js";

const CHECK_EVERY_MS = 15_000;
const SOON_MS = 5000; // while it has no chapters yet

export function book({ args: [workId], signal: left }) {
  const screen = h("main", { class: "book-page" });
  let view = new AbortController(); // ends with the screen, and when the page is loaded again
  left.addEventListener("abort", () => view.abort());
  const load = async () => {
    view.abort();
    if (left.aborted) return;
    view = new AbortController();
    const { signal } = view;
    screen.replaceChildren(bar(), h("div", { class: "screen" }, loading("Opening the book")));
    try {
      const [found, me, removed] = await Promise.all([api.book(workId), api.me(), api.removed(workId).catch(() => ({}))]);
      if (!signal.aborted) await page(screen, { book: found, removed, read: new Set(me.listened[workId]), usual: me.settings.playback_speed, signal, reload: load });
    } catch (error) {
      if (!signal.aborted) screen.replaceChildren(bar(), h("div", { class: "screen" }, problem(error, load)));
    }
  };
  load();
  return screen;
}

const bar = (...tools) => h("div", { class: "bar" }, iconButton("back", "Back", back), ...tools);

async function page(screen, { book: b, removed, read, usual, signal, reload }) {
  player.usualSpeed ??= usual;
  const chapters = listOf(b);
  const mine = () => player.book?.work_id === b.work_id;
  const nowId = () => (mine() ? player.section.id : b.progress?.section_id);
  const rate = () => (mine() ? player.speed : b.progress?.speed ?? usual ?? SPEED.usual);

  const start = (index, section, position = 0) => {
    if (mine() && player.section.id === section.id) player.play();
    else if (chapters.skipped) player.open(b, chapters, index, section, { position });
    else player.openIn(b, new Chapters(b.work_id, b.sections), section, { position }); // in the list without the skipped ones, places change when some are fetched
    showPlayer();
  };

  /** Chapters were removed or put back: `check` sees that there are more or fewer. */
  const removalDone = (lists) => { removed = lists; say(); check(); };
  const say = () => above.replaceChildren(...lines());
  const picks = picking(b, { say, redraw: () => { say(); list.refresh(); } }, removalDone);

  const list = chapterList(chapters, (section, index, row) => {
    if (picks.on) { row.className = "chapter"; return picks.row(section); }
    const now = section.id === nowId();
    const done = read.has(section.number);
    const failed = section.status === "error";
    row.className = ["chapter", now && "now", done && "read", !isReady(section) && "waiting"].filter(Boolean).join(" ");
    const info = now ? "Now" : failed ? "Failed" : section.skipped ? "Skipped" : !isReady(section) ? "Not ready" : section.status !== "audio_ready" ? "Updating" : done ? "Read"
      : section.render.duration_s ? `${minutes(section.render.duration_s, rate())} min` : "";
    const menu = () => chapterMenu({ book: b, section, index, chapters, read, changed, play: () => start(index, section), get: () => getSkipped(b, { section_id: section.id }, check),
      remove: () => removeChapters(b, [section.id], removalDone, { name: nameOf(section).replace(/^C/, "c") }), pick: () => picks.start(section) });
    return [
      h("button", {
        class: "open", type: "button", disabled: !isReady(section) && !failed && !section.skipped, "aria-current": now ? "true" : undefined,
        onclick: () => (failed || section.skipped ? menu() : start(index, section, now && !mine() ? b.progress.position_s : 0)),
      }, h("span", { class: "number" }, isNumbered(section) ? count(numberOf(section)) : ""), h("span", { class: "title" }, titleOf(section)), h("span", { class: "muted" }, info)),
      iconButton("more", `More for ${nameOf(section).replace(/^C/, "c")}`, menu),
    ];
  }, (error) => toast(explain(error), { name: "Try again", go: () => list.refresh() }));

  /** After an edit: show it. `index` when a chapter's own data changed on the server. */
  const changed = async (index) => {
    if (index !== undefined) { chapters.forget(index); await chapters.load(index).catch(() => {}); }
    list.refresh();
  };

  const lines = () => (picks.on ? [picks.line()] : [skippedLine(b, () => check(), reload), ...removedLines(b, removed, removalDone)].filter(Boolean));
  const above = h("div", {}, ...lines());
  const [words, main] = [h("p", { class: "muted" }), h("div", {})];
  const sayWhere = () => { words.textContent = summary(mine() ? { ...b, progress: player.book.progress ?? b.progress } : b); };
  const original = originalOf(b);
  const header = () => {
    sayWhere();
    if (original && !b.sections && b.acquire_state === "failed") { // nothing to play, but it can be read over there
      main.replaceChildren(button("Open original site", { main: true, icon: "external", href: original.href, outside: true }));
      return;
    }
    main.replaceChildren(mine() && player.playing
      ? wide.matches ? button("Pause", { main: true, icon: "pause", onclick: () => player.pause() }) : button("Open player", { main: true, href: "#/player" })
      : button(b.progress || mine() ? "Resume" : "Start", { main: true, icon: "play", onclick: resume }));
  };
  const resume = async () => {
    if (mine()) { player.play(); showPlayer(); return; }
    try {
      const found = await player.resume(b, { signal });
      if (found) showPlayer();
      else if (found === false) toast(b.progress ? "That chapter isn’t ready to play" : "The first chapter isn’t ready yet");
    } catch (error) { toast(explain(error)); }
  };

  header();
  let jump = chapters.total > 0 && await jumpBar(b, chapters, list);
  if (signal.aborted) return;
  screen.replaceChildren(
    bar(h("div", { class: "quick" }, quickActions(b, reload).map(toolButton)), iconButton("more", "More for this book", () => bookMenu(b, reload, () => picks.start()))),
    h("div", { class: "head" }, cover(b, 92), h("div", { class: "about" }, h("div", {}, h("h1", {}, titleLine(b.title, original)), untranslated(b), words), main)),
    h("div", { class: "paper" }, jump, above, list.el));

  let shown = nowId();
  let wasPlaying = player.playing;
  player.addEventListener("change", () => {
    if (nowId() === shown && wasPlaying === player.playing) return;
    if (nowId() !== shown) list.refresh();
    [shown, wasPlaying] = [nowId(), player.playing];
    header();
  }, { signal });
  wide.addEventListener("change", header, { signal });
  player.addEventListener("read", (e) => { if (mine()) { read.add(e.detail.number); list.refresh(); } }, { signal });

  /** Chapters arrive and get translated and narrated while the page is open. The book's own answer is
   *  small, so that is what is asked for; the chapters follow only when it changed. */
  const state = (work) => JSON.stringify([work.sections, work.status_counts, work.acquire_state, work.problem, work.reading, work.skipped?.count]);
  let checking = false;
  let again = false; // something changed while one was under way
  const check = async () => {
    if (checking) again = true;
    if (checking || document.hidden) return;
    checking = true;
    try {
      const work = await api.work(b.work_id);
      if (signal.aborted || state(work) === state(b)) return;
      const { sections, status_counts, acquire_state, problem, reading, skipped, start: first, last_number } = work;
      if (!b.sections && sections) { reload(); return; }
      const more = sections !== b.sections;
      await list.update();
      if (signal.aborted) return;
      Object.assign(b, { sections, status_counts, acquire_state, problem, reading, skipped, start: first, last_number });
      say();
      if (sections) sayWhere(); else header();
      if (more && !jump.contains(document.activeElement)) {
        const bar = await jumpBar(b, chapters, list);
        jump.replaceWith(bar);
        jump = bar;
      }
    } catch { /* the next check tries again */ } finally { checking = false; }
    if (again) { again = false; check(); }
  };
  const timer = setInterval(check, b.sections ? CHECK_EVERY_MS : SOON_MS);
  signal.addEventListener("abort", () => clearInterval(timer));

  await list.show(await place(b, chapters, mine()), { before: true });
}

/** Text with a small icon after it, which never ends up alone on a line: the last word (or characters, in
 *  Chinese) goes with it. */
function endingIn(text, picture) {
  const last = text.match(/[\u2e80-\uffef]{1,2}$|[^\s\u2e80-\uffef]{1,16}$/)?.[0] ?? "";
  return [text.slice(0, text.length - last.length), h("span", { class: "ending" }, last, "\u00a0", picture)];
}

/** The title opens the book's page on the site it came from. */
const titleLine = (title, original) => (original
  ? h("a", { class: "original", href: original.href, title: `Open on ${original.host}`, ...OUTSIDE }, endingIn(title, icon("external", 15)))
  : title);

/** The title in the book's own language. Tapping copies it, to look the book up elsewhere; browsers only allow
 *  that on a secure address, so anywhere else it is plain text to select. */
function untranslated({ title, original_title: text, source_lang: lang }) {
  if (!text || text === title) return null;
  if (!navigator.clipboard) return h("p", { class: "untranslated", lang }, text);
  const copy = () => navigator.clipboard.writeText(text).then(() => toast("Original title copied"), () => toast("Couldn’t copy the title"));
  return h("button", { class: "untranslated", type: "button", title: "Copy the original title", onclick: copy },
    h("span", { lang }, endingIn(text, icon("copy", 14))));
}

const listOf = (b) => (b.skipped?.hidden ? new Chapters(b.work_id, b.sections - b.skipped.count, { skipped: false }) : new Chapters(b.work_id, b.sections));

/** Where the list opens: at the current chapter, or where the book starts. */
async function place(b, chapters, mine) {
  if (mine) return chapters.findSection(player.section);
  if (!b.progress) return chapters.findSection({ ordinal: b.start ?? 1 });
  return api.section(b.progress.section_id).then((section) => chapters.findSection(section)).catch(() => 0);
}

/** "Jump to" and the number box. Both only scroll: the list always holds every chapter (Alan). */
async function jumpBar(b, chapters, list) {
  const first = await chapters.load(0);
  const highest = b.last_number ?? chapters.total;
  const step = highest > 300 ? 100 : 20;
  const go = async (n) => list.show(await chapters.find(n));
  const starts = Array.from({ length: Math.ceil(highest / step) }, (_, i) => i * step + 1)
    .filter((n) => !first || n + step > numberOf(first)); // a book can begin at a later chapter
  const jump = h("select", {
    "aria-label": "Jump to chapters",
    onchange: () => { const n = Number(jump.value); jump.value = ""; box.value = ""; if (n) go(n); },
  }, h("option", { value: "" }, "Jump to"),
  starts.map((n) => h("option", { value: n }, `${count(n)} to ${count(Math.min(highest, n + step - 1))}`)));
  let typing;
  const box = h("input", {
    inputmode: "numeric", "aria-label": "Jump to chapter number", placeholder: "Chapter no.",
    oninput: () => {
      box.value = box.value.replace(/\D/g, "");
      clearTimeout(typing);
      const n = Number(box.value);
      if (n) typing = setTimeout(() => go(n), 250);
    },
  });
  return h("div", { class: "jump" }, jump, box);
}
