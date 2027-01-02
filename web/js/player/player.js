/** The one thing that plays. Screens show it and tell it what to do; it lives on between them.
 *
 *  Events: "change" (chapter, playing, speed, sleep timer, problem) and "time" (position). */
import * as api from "../api.js";
import { Chapters, isNumbered, isReady, nameOf, numberOf, titleOf } from "../chapters.js";
import { audioAddress, tryPlainAudio } from "./audio-address.js";
import { SleepTimer } from "./sleep.js";

export const SKIP_S = 15;
export const SPEED = { min: 0.5, max: 3, step: 0.1, usual: 2 };
/** The nearest speed the player has. */
export const nearestSpeed = (x) => Math.min(SPEED.max, Math.max(SPEED.min, Math.round(x * 10) / 10));
const SAVE_EVERY_MS = 10_000;
const GIVE_UP_MS = 600_000; // on a save that failed: by then it could undo a newer place from another device
const READ_AT = 0.9;      // of a chapter: counts as read
const LOOK_AHEAD_AT = 0.8; // of a chapter: make sure the next one is known and downloading
const MOST_SEEKS = 5;
const MOST_SKIPPED = 20;  // chapters that aren't ready, before giving up on finding the next one

class Player extends EventTarget {
  #audio = new Audio();
  #next = null;           // {index, section} once known, so the change of chapter needs no waiting
  #ahead = null;          // an Audio that downloads the next chapter
  #target = null;         // where a seek is going, until the browser has really got there
  #tries = 0;
  #wanted = false;        // the listener wants sound, even if the phone paused it
  #marked = "";           // the section already marked as read
  #lock = null;
  #saved = 0;             // when
  #unsaved = new Map();   // work id -> {progress, since}, until the server has it
  #known = null;          // the place the server had, as far as this device knows
  #warned = false;        // about saves that fail: once, not every ten seconds
  #heard = false;         // something to save: opening a book isn't, so it can't undo another device's place

  book = null;
  chapters = null;
  index = 0;
  section = null;
  speed = SPEED.usual;
  sleep = new SleepTimer();
  problem = null;         // "unreachable" or "storage" when the audio didn't load

  constructor() {
    super();
    const audio = this.#audio;
    audio.preload = "auto";
    audio.preservesPitch = true;
    audio.addEventListener("loadedmetadata", () => {
      if (this.#target) audio.currentTime = Math.min(this.#target, Math.max(0, audio.duration - 1));
      else this.#target = null;
      audio.playbackRate = this.speed;
      this.#emit("time");
    });
    audio.addEventListener("seeked", () => this.#arrived());
    audio.addEventListener("play", () => { this.#holdLock(); this.#emit("change"); });
    audio.addEventListener("pause", () => {
      if (audio.ended) return; // "ended" follows and decides what happens next
      this.#dropLock();
      this.save();
      this.#emit("change");
    });
    audio.addEventListener("timeupdate", () => this.#tick());
    audio.addEventListener("ended", () => this.#ended());
    audio.addEventListener("error", () => this.#failed());
    // Phones slow timers down in the background, so the sleep timer is also checked on every tick of the audio.
    setInterval(() => {
      this.#checkSleep();
      if (this.sleep.on) this.#emit("change");
      if (Date.now() - this.#saved > SAVE_EVERY_MS) this.#sendUnsaved();
    }, 1000);
    document.addEventListener("visibilitychange", () => {
      if (document.visibilityState === "hidden") { this.save(); this.#sendUnsaved(); }
      else if (this.#wanted && audio.paused && !audio.ended && audio.readyState >= 2) this.play(); // the phone paused it, not the listener
      else this.#catchUp();
    });
    window.addEventListener("focus", () => this.#catchUp());
    window.addEventListener("pagehide", () => { this.save(); this.#sendUnsaved(); });
  }

  get playing() { return !this.#audio.paused && !this.problem; }
  get duration() { return Number.isFinite(this.#audio.duration) ? this.#audio.duration : this.section?.render?.duration_s ?? 0; }
  get position() { return this.#target ?? this.#audio.currentTime; }
  get title() { return titleOf(this.section); }
  get number() { return numberOf(this.section); }
  /** "Chapter 12, The Book", or only the book for a chapter without a number: its title is shown anyway. */
  get place() { return isNumbered(this.section) ? `${nameOf(this.section)}, ${this.book.title}` : this.book.title; }

  /** Put a chapter in the player. Called straight from a tap when possible: phones only allow sound then. */
  open(book, chapters, index, section, { position = 0, play = true } = {}) {
    if (this.section) this.save();
    if (this.book?.work_id !== book.work_id) {
      this.#known = null;
      this.speed = book.progress?.speed ?? this.usualSpeed ?? SPEED.usual;
    }
    Object.assign(this, { book, chapters, index, section, problem: null });
    this.#target = position;
    this.#tries = 0;
    this.#saved = 0; // so the first sound saves the new chapter
    this.#heard = false;
    this.#next = this.#ahead = null;
    this.#audio.src = audioAddress(section.render);
    this.#audio.defaultPlaybackRate = this.#audio.playbackRate = this.speed;
    if (play) this.play();
    this.#emit("change");
    this.#findNext();
  }

  /** Put the bookmarked chapter of a book in the player. False when it can't be played yet, undefined
   *  when it no longer should: the screen that asked is gone, or something else was opened meanwhile. */
  async resume(book, { play = true, section, signal } = {}) {
    const before = this.section;
    const late = () => signal?.aborted || this.section !== before;
    if (late()) return undefined;
    const chapters = new Chapters(book.work_id, book.sections);
    if (!book.progress) {
      const index = await chapters.findSection({ ordinal: book.start ?? 1 }); // after the skipped ones
      const first = await chapters.load(index);
      if (late()) return undefined;
      if (!first || !isReady(first)) return false;
      this.open(book, chapters, index, first, { play });
      return true;
    }
    const here = section ?? await api.section(book.progress.section_id);
    if (late()) return undefined;
    if (here.removed) { // since then: go on after it
      const index = await chapters.findSection(here);
      const next = await chapters.load(index);
      if (late()) return undefined;
      if (!next || next.ordinal < here.ordinal || !isReady(next)) return false;
      this.open(book, chapters, index, next, { play });
      this.#known = book.progress;
      return true;
    }
    if (!isReady(here)) return false;
    this.openIn(book, chapters, here, { position: book.progress.position_s, play });
    this.#known = book.progress;
    return true;
  }

  /** `open` for a section whose place in `chapters`, a list of all of them, isn't known. */
  openIn(book, chapters, here, options) {
    // The ordinal is the right position unless a chapter was removed; the exact one follows below.
    this.open(book, chapters, here.ordinal - 1, here, options);
    chapters.findSection(here).then((index) => {
      if (this.section === here && index !== this.index) { this.index = index; this.#findNext(); }
    }, () => {});
  }

  play() {
    this.#wanted = true;
    if (this.problem) return this.retry();
    this.#audio.play().catch((error) => {
      if (error.name === "NotAllowedError") this.#wanted = false; // no tap yet: the Play button is showing
      this.#emit("change");
    });
  }

  pause() { this.#wanted = false; this.#audio.pause(); }
  toggle() { if (this.playing) this.pause(); else this.play(); }

  seek(seconds) {
    const to = Math.max(0, Math.min(this.duration - 0.5, seconds));
    this.#target = to;
    this.#tries = 0;
    if (this.#audio.readyState) this.#audio.currentTime = to; // otherwise it begins there once loaded
    this.#heard = true;
    this.#emit("time");
  }

  skip(direction) { this.seek(this.position + direction * SKIP_S); }

  setSpeed(value) {
    this.speed = nearestSpeed(value);
    this.#audio.defaultPlaybackRate = this.#audio.playbackRate = this.speed;
    this.usualSpeed = this.speed;
    this.#heard = true;
    this.#emit("change");
    clearTimeout(this.speedTimer);
    this.speedTimer = setTimeout(() => {
      this.save();
      api.saveSetting("playback_speed", this.speed).catch(() => {});
    }, 500);
  }

  setSleep(kind, amount) {
    if (kind) this.sleep[kind](amount);
    else this.sleep.off();
    this.#emit("change");
  }

  /** Go to the next (1) or previous (-1) chapter that has audio. */
  async move(direction) {
    const from = this.section;
    try {
      const to = direction > 0 && this.#next ? this.#next : await this.#look(direction);
      if (this.section !== from) return; // another chapter or book was opened while this one looked
      if (to) this.open(this.book, this.chapters, to.index, to.section, { play: true });
      else this.#say(direction > 0 ? this.#whyNoNext() : "This is the first chapter that can be played");
    } catch {
      if (this.section === from) this.#say("Can’t reach the server");
    }
  }

  retry() {
    const position = this.position;
    this.open(this.book, this.chapters, this.index, this.section, { position });
  }

  /** Go on in another voice. `change` tells the server, which moves the saved place to the same sentence, so the
   *  place is saved first. The player closes if the new voice doesn't have this chapter yet. */
  async changeNarration(change) {
    const { book, section, playing } = this;
    this.pause();
    this.save();
    const last = this.#unsaved.get(book.work_id);
    if (last) await api.saveProgress(book.work_id, last.progress);
    this.dropUnsaved(book.work_id);
    await change();
    const fresh = await api.book(book.work_id);
    if (this.section !== section) return; // something else was opened meanwhile
    this.#heard = false;
    if (!fresh.progress) { this.close(); return; }
    if (await this.resume(fresh, { play: playing }) === false) this.close();
  }

  /** The chapter as the server has it now. If it was narrated again since, go on in the new audio. */
  renew(section) {
    if (section?.id !== this.section?.id || !isReady(section) || section.render.created_at === this.section.render.created_at) return false;
    this.chapters.forget(this.index);
    this.open(this.book, this.chapters, this.index, section, { position: this.position, play: this.#wanted });
    return true;
  }

  /** Chapters were removed from this book's list, or put back. If the one in the player was removed, the next one follows. */
  async listChanged(workId) {
    if (this.book?.work_id !== workId) return;
    const { section, chapters } = this;
    await chapters.refresh([this.index]);
    const index = await chapters.findSection(section);
    const there = await chapters.load(index);
    if (this.section !== section || !there) return;
    if (chapters.skipped) this.book.sections = chapters.total;
    const gone = there.id !== section.id;
    this.index = gone && there.ordinal > section.ordinal ? index - 1 : index;
    this.#next = this.#ahead = null;
    await this.#findNext();
    if (gone && this.section === section && this.#next) this.open(this.book, chapters, this.#next.index, this.#next.section, { play: this.playing });
  }

  /** Stop and forget the book, without saving. */
  close() {
    if (this.book) this.dropUnsaved(this.book.work_id);
    this.section = this.book = null;
    this.pause();
    this.#audio.removeAttribute("src");
    this.#audio.load();
    this.#emit("change");
  }

  /** A save that comes late puts a book back on the shelf, so a removed book must not have one waiting. */
  dropUnsaved(workId) { this.#unsaved.delete(workId); }

  save() {
    if (!this.section || !this.#heard) return;
    this.#heard = false;
    this.#saved = Date.now();
    const progress = { section_id: this.section.id, position_s: this.position, speed: this.speed };
    this.book.progress = { ...progress, number: this.section.number, shown_number: this.number, numbered: isNumbered(this.section), updated_at: new Date().toISOString() };
    this.#send(this.book.work_id, { progress, since: Date.now() });
  }

  async #send(workId, entry) {
    entry.sending = true;
    this.#unsaved.set(workId, entry);
    const settled = () => { if (this.#unsaved.get(workId) === entry) this.#unsaved.delete(workId); };
    try {
      await api.saveProgress(workId, entry.progress);
      if (this.book?.work_id === workId) this.#known = entry.progress;
      settled();
      this.#warned = false;
    } catch (error) {
      entry.sending = false;
      if (error.status >= 400 && error.status < 500) settled(); // the server refused it, and would again
      if (!this.#warned) this.#say("Your place couldn’t be saved");
      this.#warned = true;
    }
  }

  #sendUnsaved() {
    const waiting = [...this.#unsaved].filter(([, entry]) => !entry.sending);
    if (waiting.length) this.#saved = Date.now();
    for (const [workId, entry] of waiting) {
      if (Date.now() - entry.since > GIVE_UP_MS) this.#unsaved.delete(workId);
      else this.#send(workId, entry);
    }
  }

  /** Coming back to a paused player: if the listener went on in this book on another device, go there.
   *  Otherwise a tab left open for days would play the old place, and save it over the newer one. */
  async #catchUp() {
    const { book, section } = this;
    const idle = () => this.section === section && !this.playing && !this.#heard && !this.#unsaved.has(book.work_id);
    if (!section || !this.#known || !idle()) return;
    const there = await api.progress(book.work_id).catch(() => null);
    const known = this.#known;
    if (!there?.section_id || !idle() || (there.section_id === known.section_id && Math.abs(there.position_s - known.position_s) < 2)) return;
    const newer = await api.section(there.section_id).catch(() => null);
    if (newer && idle()) this.resume({ ...book, progress: there }, { play: false, section: newer });
  }

  /** Chromium sometimes answers a seek made right after loading by starting at 0 (3 times in 48 in
   *  tests), which would lose the listener's place. So check, and seek again. */
  #arrived() {
    if (this.#target === null) return;
    const off = Math.abs(this.#audio.currentTime - Math.min(this.#target, this.#audio.duration - 1));
    if (off > 2 && this.#tries < MOST_SEEKS) { this.#tries += 1; this.#audio.currentTime = this.#target; return; }
    this.#target = null;
    this.#emit("time");
  }

  #emit(name) { this.dispatchEvent(new Event(name)); }
  #say(message) { this.dispatchEvent(new CustomEvent("message", { detail: message })); }

  #tick() {
    this.#checkSleep();
    this.#emit("time");
    if (!this.playing || this.#target !== null) return;
    this.#heard = true;
    if (Date.now() - this.#saved > SAVE_EVERY_MS) this.save();
    const done = this.position / (this.duration || Infinity);
    if (done > READ_AT) this.#markRead();
    if (done > LOOK_AHEAD_AT && !this.#ahead) this.#lookAhead();
  }

  #checkSleep() {
    if (!this.sleep.timeUp()) return;
    this.pause();
    this.#say("The sleep timer stopped playback");
    this.#emit("change");
  }

  #markRead() {
    if (this.#marked === this.section.id || this.section.number === null) return;
    this.#marked = this.section.id;
    api.setRead(this.book.work_id, this.section.number, true).catch(() => { this.#marked = ""; });
    this.dispatchEvent(new CustomEvent("read", { detail: this.section }));
  }

  /** Runs with the screen off, where phones may freeze a page that goes quiet: no waiting before the next sound. */
  #ended() {
    this.#markRead();
    const stop = this.sleep.chapterEnded();
    if (stop) { this.#wanted = false; this.#say("The sleep timer stopped playback"); }
    if (this.#next) {
      this.open(this.book, this.chapters, this.#next.index, this.#next.section, { play: !stop });
      if (stop) { this.#dropLock(); this.#heard = true; this.save(); }
      return;
    }
    this.#heard = true;
    this.save();
    if (!stop) { this.move(1).then(() => { if (!this.playing) this.#dropLock(); }); }
    else this.#dropLock();
    this.#emit("change");
  }

  #whyNoNext() { return this.index >= this.chapters.total - 1 ? "That was the last chapter" : "The next chapter isn’t ready yet"; }

  async #look(direction) {
    const { chapters, index: from } = this; // they change when something else is opened
    for (let step = 1; step <= MOST_SKIPPED; step++) {
      const index = from + direction * step;
      const section = await chapters.load(index);
      if (!section) return null;
      if (isReady(section)) return { index, section };
    }
    return null;
  }

  async #findNext() {
    const from = this.section;
    const next = await this.#look(1).catch(() => null);
    if (this.section === from) this.#next = next;
  }

  /** Near the end: look again if the next chapter wasn't ready before, then start downloading it. */
  async #lookAhead() {
    this.#ahead = new Audio();
    const mine = this.#ahead;
    if (!this.#next || this.#next.index > this.index + 1) {
      this.chapters.forget(this.index + 1);
      await this.#findNext();
    }
    if (this.#ahead === mine && this.#next) { mine.preload = "auto"; mine.src = audioAddress(this.#next.section.render); }
  }

  async #failed() {
    const section = this.section;
    if (!section || !this.#audio.error) return;
    const why = await api.audioProblem(section.render.audio_url);
    const now = why ? null : await api.section(section.id).catch(() => null); // its file may have been replaced
    if (this.section !== section || (now && this.renew(now))) return;
    if (!why && tryPlainAudio(section.render, this.#audio.src)) {
      this.open(this.book, this.chapters, this.index, section, { position: this.position, play: this.#wanted });
      return;
    }
    this.problem = why ?? "storage";
    this.pause();
    this.#dropLock();
    this.#emit("change");
  }

  /** While a page holds a Web Lock, browsers don't freeze it in the background. */
  #holdLock() {
    if (this.#lock || !navigator.locks) return;
    navigator.locks.request("read-aloud-playing", () => new Promise((release) => { this.#lock = release; })).catch(() => {});
  }

  #dropLock() { this.#lock?.(); this.#lock = null; }
}

export const player = new Player();
