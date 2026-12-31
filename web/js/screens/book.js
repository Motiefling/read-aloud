import * as api from "../api.js";
import { Chapters, isReady, numberOf, titleOf } from "../chapters.js";
import { h } from "../dom.js";
import { count, minutes } from "../format.js";
import { back, showPlayer } from "../navigate.js";
import { button, iconButton } from "../parts/buttons.js";
import { chapterList } from "../parts/chapter-list.js";
import { cover } from "../parts/cover.js";
import { icon } from "../parts/icons.js";
import { loading, problem } from "../parts/notice.js";
import { toast } from "../parts/toast.js";
import { explain } from "../actions.js";
import { player, SPEED } from "../player/player.js";
import { summary } from "../shelf-model.js";
import { wide } from "../wide.js";
import { bookMenu, chapterMenu } from "./book-menus.js";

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
      const [found, me] = await Promise.all([api.book(workId), api.me()]);
      if (!signal.aborted) await page(screen, { book: found, read: new Set(me.listened[workId]), usual: me.settings.playback_speed, signal, reload: load });
    } catch (error) {
      if (!signal.aborted) screen.replaceChildren(bar(), h("div", { class: "screen" }, problem(error, load)));
    }
  };
  load();
  return screen;
}

const bar = (...tools) => h("div", { class: "bar" }, iconButton("back", "Back", back), ...tools);

async function page(screen, { book: b, read, usual, signal, reload }) {
  player.usualSpeed ??= usual;
  const chapters = new Chapters(b.work_id, b.sections);
  const mine = () => player.book?.work_id === b.work_id;
  const nowId = () => (mine() ? player.section.id : b.progress?.section_id);
  const rate = () => (mine() ? player.speed : b.progress?.speed ?? usual ?? SPEED.usual);

  const start = (index, section, position = 0) => {
    if (!(mine() && player.section.id === section.id)) player.open(b, chapters, index, section, { position });
    else player.play();
    showPlayer();
  };

  const list = chapterList(chapters, (section, index, row) => {
    const now = section.id === nowId();
    const done = read.has(section.number);
    const failed = section.status === "error";
    row.className = ["chapter", now && "now", done && "read", !isReady(section) && "waiting"].filter(Boolean).join(" ");
    const info = now ? "Now" : failed ? "Failed" : !isReady(section) ? "Not ready" : section.status !== "audio_ready" ? "Updating" : done ? "Read"
      : section.render.duration_s ? `${minutes(section.render.duration_s, rate())} min` : "";
    const menu = () => chapterMenu({ book: b, section, index, chapters, read, changed, play: () => start(index, section) });
    return [
      h("button", {
        class: "open", type: "button", disabled: !isReady(section) && !failed, "aria-current": now ? "true" : undefined,
        onclick: () => (failed ? menu() : start(index, section, now && !mine() ? b.progress.position_s : 0)),
      }, h("span", { class: "number" }, count(numberOf(section))), h("span", { class: "title" }, titleOf(section)), h("span", { class: "muted" }, info)),
      iconButton("more", `More for chapter ${count(numberOf(section))}`, menu),
    ];
  }, (error) => toast(explain(error), { name: "Try again", go: () => list.refresh() }));

  /** After an edit: show it. `index` when a chapter's own data changed on the server. */
  const changed = async (index) => {
    if (index !== undefined) { chapters.forget(index); await chapters.load(index).catch(() => {}); }
    list.refresh();
  };

  const [words, main] = [h("p", { class: "muted" }), h("div", {})];
  const say = () => { words.textContent = summary(mine() ? { ...b, progress: player.book.progress ?? b.progress } : b); };
  const header = () => {
    say();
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
  let jump = b.sections > 0 && await jumpBar(chapters, list);
  if (signal.aborted) return;
  screen.replaceChildren(
    bar(iconButton("more", "More for this book", () => bookMenu(b, reload))),
    h("div", { class: "head" }, cover(b, 92), h("div", { class: "about" }, h("div", {}, h("h1", {}, b.title), words), main)),
    h("div", { class: "paper" }, jump, list.el));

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
  const state = (work) => JSON.stringify([work.sections, work.status_counts, work.acquire_state, work.reading]);
  let checking = false;
  const check = async () => {
    if (checking || document.hidden) return;
    checking = true;
    try {
      const work = await api.work(b.work_id);
      if (signal.aborted || state(work) === state(b)) return;
      const { sections, status_counts, acquire_state, reading } = work;
      if (!b.sections && sections) { reload(); return; }
      const more = sections !== b.sections;
      await list.update();
      if (signal.aborted) return;
      Object.assign(b, { sections, status_counts, acquire_state, reading });
      say();
      if (more && !jump.contains(document.activeElement)) {
        const bar = await jumpBar(chapters, list);
        jump.replaceWith(bar);
        jump = bar;
      }
    } catch { /* the next check tries again */ } finally { checking = false; }
  };
  const timer = setInterval(check, b.sections ? CHECK_EVERY_MS : SOON_MS);
  signal.addEventListener("abort", () => clearInterval(timer));

  await list.show(await place(b, chapters, mine()), { before: true });
}

/** Where the list opens: at the current chapter. */
async function place(b, chapters, mine) {
  if (mine) return player.index;
  if (!b.progress) return 0;
  return api.section(b.progress.section_id).then(chapters.findSection).catch(() => 0);
}

/** "Jump to" and the number box. Both only scroll: the list always holds every chapter (Alan). */
async function jumpBar(chapters, list) {
  const last = await chapters.load(chapters.total - 1);
  const highest = Math.max(chapters.total, last ? numberOf(last) : 0);
  const step = highest > 300 ? 100 : 20;
  const go = async (n) => list.show(await chapters.find(n));
  const starts = Array.from({ length: Math.ceil(highest / step) }, (_, i) => i * step + 1);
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
