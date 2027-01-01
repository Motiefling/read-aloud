/** Read along: the chapter's text, with the sentence being read marked. Tapping a sentence goes there. */
import { explain } from "../actions.js";
import * as api from "../api.js";
import { h } from "../dom.js";
import { count } from "../format.js";
import { back } from "../navigate.js";
import { button, iconButton } from "../parts/buttons.js";
import { keepAwake } from "../parts/keep-awake.js";
import { loading, notice, problem } from "../parts/notice.js";
import { textEditor } from "../parts/text-editor.js";
import { follow, left, playButton, skipButton } from "../parts/player-parts.js";
import { toast } from "../parts/toast.js";
import { player } from "../player/player.js";
import { toSentence } from "../player/sentences.js";
import { withPlayer } from "./with-player.js";

const NEAR_S = 0.05; // a seek can land just before the sentence it was for
const LOOK_AGAIN_MS = 10_000; // for the new audio of a corrected chapter
const calm = matchMedia("(prefers-reduced-motion: reduce)");

/** What a stop point kept from being translated, to check that nothing of the story is missing. */
const leftOut = ({ stop, lang, paragraphs }) => h("details", { class: "left-out" },
  h("summary", {}, `Left out from here on: an author’s note, going by the stop point “${stop}”`), paragraphs.map((p) => h("p", { lang }, p)));

export const read = withPlayer((signal) => {
  let shown; // the section on screen
  let spots = []; // [{el, start}] in order; empty when the sentences have no times
  let current;
  let keepUp = true; // until the reader scrolls
  let editing = false; // then the text stays, whatever the player goes on to
  let timer;
  const place = h("p", { class: "muted" });
  const rest = h("p", {});
  const text = h("article", { onclick: tap, onkeydown: keys });
  const page = h("div", { class: "text", tabindex: 0, role: "region", "aria-label": "Chapter text" }, text);
  const again = h("button", { class: "btn main return", type: "button", hidden: true, onclick: () => { stay(true); show(); } }, "Back to the voice");
  const pencil = iconButton("edit", "Correct the text", edit);
  const ending = h("div", { class: "ending", hidden: true });

  function stay(on) {
    keepUp = on;
    again.hidden = on || !spots.length;
  }

  async function load() {
    const { section } = player;
    clearTimeout(timer);
    shown = section;
    spots = [];
    current = null;
    stay(true);
    text.replaceChildren(h("h1", {}, player.title), loading("Loading the text"));
    page.scrollTop = 0;
    try {
      const found = await api.sectionText(section.id);
      if (signal.aborted || shown !== section) return;
      const sentence = ({ text: words, start_s: start }) => {
        const el = h("span", found.timed ? { class: "timed", role: "button", tabindex: -1 } : {}, words);
        if (found.timed) spots.push({ el, start });
        return el;
      };
      text.lang = found.lang;
      text.replaceChildren(...[
        h("h1", {}, player.title),
        found.narrating && h("p", { class: "muted" }, "This text was changed or its narration asked for again. Until the new one is ready, you hear the old one."),
        !found.timed && !found.narrating && h("p", { class: "muted" }, "This chapter was narrated without sentence times, so the sentence being read can’t be marked. Narrating it again adds them."),
        ...found.paragraphs.map((p) => h("p", { "data-block": p.block_id }, p.sentences.flatMap((s) => [sentence(s), " "]))),
        found.left_out && leftOut(found.left_out),
      ].filter(Boolean));
      show();
      if (found.narrating || (found.narrated_at && found.narrated_at !== section.render.created_at)) lookAgain(section, found.narrating ? LOOK_AGAIN_MS : 0);
    } catch (error) {
      if (signal.aborted || shown !== section) return;
      text.replaceChildren(h("h1", {}, player.title), error.status === 404
        ? notice("The text of this chapter isn’t there", "The server couldn’t find it. The chapter itself still plays.", button("Try again", { onclick: load }))
        : problem(error, load));
    }
  }

  /** Until the chapter's new audio is there. The player going on in it brings the new text as well. */
  function lookAgain(section, wait) {
    timer = setTimeout(async () => {
      const now = await api.section(section.id).catch(() => null);
      if (signal.aborted || editing || shown !== section || player.section !== section) return;
      if (!player.renew(now) && now?.status !== "audio_ready") lookAgain(section, LOOK_AGAIN_MS);
    }, wait);
  }

  /** The paragraph at the top of the page, so changing to and from editing keeps the place. */
  const atTop = () => [...text.querySelectorAll("[data-block]")].find((p) => p.getBoundingClientRect().bottom > page.getBoundingClientRect().top + 8)?.dataset.block;
  const goTo = (block) => { text.querySelector(`[data-block="${CSS.escape(block ?? "")}"]`)?.scrollIntoView({ block: "start" }); };

  async function edit() {
    const section = shown;
    const [title, block] = [text.querySelector("h1").textContent, atTop()];
    pencil.disabled = true;
    try {
      const editor = await textEditor(section, { title, again: () => { if (!signal.aborted && shown === section) edit(); }, done: async () => {
        const here = atTop();
        edited(false);
        await load();
        goTo(here);
      } });
      if (signal.aborted || shown !== section) return;
      edited(true);
      text.replaceChildren(...editor.text);
      ending.replaceChildren(editor.bar);
      goTo(block);
    } catch (error) {
      toast(explain(error));
    } finally {
      pencil.disabled = false;
    }
  }

  function edited(on) {
    editing = on;
    clearTimeout(timer);
    [spots, current] = [[], null];
    stay(true);
    pencil.hidden = on;
    ending.hidden = !on;
  }

  /** The last sentence that starts at or before `seconds`. */
  function at(seconds) {
    let [low, high] = [0, spots.length - 1];
    while (low < high) {
      const mid = Math.ceil((low + high) / 2);
      if (spots[mid].start <= seconds + NEAR_S) low = mid; else high = mid - 1;
    }
    return spots[low]?.el;
  }

  function show() {
    const el = at(player.position);
    if (el !== current) {
      current?.removeAttribute("aria-current");
      el?.setAttribute("aria-current", "true");
      if (el && !text.contains(document.activeElement)) reach(el);
      current = el;
    }
    if (el && keepUp) bringIn(el);
  }

  /** Moves the page only when the sentence is about to leave it, and then far enough to read on for a while. */
  function bringIn(el) {
    const [box, line] = [page.getBoundingClientRect(), el.getBoundingClientRect()];
    if (line.top >= box.top && line.bottom <= box.top + box.height * 0.75) return;
    page.scrollTo({ top: page.scrollTop + line.top - box.top - box.height * 0.2, behavior: calm.matches ? "auto" : "smooth" });
  }

  function tap(e) {
    if (!getSelection().isCollapsed) return; // selecting words isn’t a tap
    jump(e.target);
    document.activeElement?.blur(); // so the arrow keys move the voice, not the focus
  }

  function jump(el) {
    const spot = spots.find((s) => s.el === el);
    if (!spot) return;
    stay(true);
    player.seek(spot.start);
  }

  /** Tab stops at one sentence, not at hundreds: the arrows go on from there. */
  function reach(el) {
    text.querySelector('[tabindex="0"]')?.setAttribute("tabindex", -1);
    el.setAttribute("tabindex", 0);
  }

  function keys(e) {
    const i = spots.findIndex((s) => s.el === e.target);
    const to = spots[i + { ArrowRight: 1, ArrowLeft: -1 }[e.key]]?.el;
    if (i < 0 || !(to || e.key === "Enter" || e.key === " ")) return;
    e.preventDefault();
    if (to) { reach(to); to.focus(); } else { e.stopPropagation(); jump(e.target); }
  }

  for (const name of ["wheel", "touchmove", "keydown"]) {
    page.addEventListener(name, (e) => { if (name !== "keydown" || /^(Arrow|Page|Home|End| )/.test(e.key)) stay(false); }, { signal, passive: true });
  }
  page.addEventListener("pointerdown", (e) => { if (e.target === page && e.offsetX >= page.clientWidth) stay(false); }, { signal }); // the scrollbar
  follow(signal, () => {
    if (!player.section) return;
    place.textContent = `Chapter ${count(player.number)}, ${player.book.title}`;
    if (shown !== player.section && !editing) load();
  }, "change");
  follow(signal, () => { rest.textContent = player.problem ? "The audio didn’t load" : left(); if (shown === player.section) show(); }, "change", "time");
  signal.addEventListener("abort", () => clearTimeout(timer));
  keepAwake(signal);
  return h("main", { class: "read-along" },
    h("div", { class: "bar" }, place, h("div", { class: "tools" }, pencil, iconButton("close", "Close read along", back))),
    page, again, ending,
    h("div", { class: "reading" }, playButton(signal, { size: 28, class: "icon-btn" }), rest,
      skipButton(-1, 32, { class: "icon-btn" }), iconButton("back", "Previous sentence", () => toSentence(-1)),
      iconButton("forward", "Next sentence", () => toSentence(1)), skipButton(1, 32, { class: "icon-btn" })));
});
