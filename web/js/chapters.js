/** One book's chapters, fetched a page at a time as they are needed: a 2,400-chapter list is
 *  megabytes, and most of it is never looked at. Positions are 0-based places in reading order. */
import * as api from "./api.js";

const PAGE = 100;

/** The number people know a chapter by. Sites skip numbers, so it isn't always the position. `section.number` is what
 *  the server calls it: another one in a book that was added from a later chapter (D54). */
export const numberOf = (section) => section.shown_number ?? section.number ?? section.ordinal;

/** "Chapter 12: A Plain Box" is shown beside its number already, so only "A Plain Box" is kept. Not in the
 *  original title: a book from a file counts its preface too, so its "Chapter 1" can be number 3. */
export function titleOf(section) {
  const translated = section.title_translated ?? "";
  return translated.replace(/^chapter\s+\d+\s*[:：.,–—-]?\s*/i, "") || translated
    || (section.title !== "Untitled" && section.title) || `Chapter ${numberOf(section)}`;
}

/** Can be played. A chapter that is being narrated again keeps its old audio until then. */
export const isReady = (section) => Boolean(section.render?.audio_url);

export class Chapters {
  /** `skipped`: false for a list without the chapters that were never fetched. */
  constructor(workId, total, { skipped = true } = {}) {
    Object.assign(this, { workId, total, skipped });
    this.pages = new Map(); // page number -> sections, or the promise of them
  }

  /** The section if it has arrived, otherwise undefined. */
  at(index) {
    const page = this.pages.get(Math.floor(index / PAGE));
    return Array.isArray(page) ? page[index % PAGE] : undefined;
  }

  /** The section, fetched if needed. undefined past the end. */
  async load(index) {
    if (index < 0 || index >= this.total) return undefined;
    const n = Math.floor(index / PAGE);
    if (!this.pages.has(n)) this.pages.set(n, this.#fetch(n));
    return (await this.pages.get(n))[index % PAGE];
  }

  async #fetch(n) {
    try {
      const { sections, total } = await api.sections(this.workId, n * PAGE, PAGE, this.skipped);
      this.total = total;
      this.pages.set(n, sections);
      return sections;
    } catch (error) {
      this.pages.delete(n); // so the next look tries again
      throw error;
    }
  }

  /** Fetch these positions again and drop the other pages. What is there stays until the answer is. */
  async refresh(indexes) {
    const keep = new Set(indexes.filter((i) => i >= 0).map((i) => Math.floor(i / PAGE)));
    for (const n of [...this.pages.keys()]) if (!keep.has(n)) this.pages.delete(n);
    await Promise.all([...keep].map(async (n) => {
      const { sections, total } = await api.sections(this.workId, n * PAGE, PAGE, this.skipped);
      this.total = total;
      this.pages.set(n, sections);
    }));
  }

  /** Forget what might be out of date: the page around `index`, or everything. */
  forget(index) {
    if (index === undefined) this.pages.clear();
    else this.pages.delete(Math.floor(index / PAGE));
  }

  /** The first position whose number (or ordinal) is at least `n`. Both only go up along the book and
   *  by at least 1 each time, so the distance in value says how far away it can be at most. */
  async find(n, value = numberOf) {
    let low = 0;
    let high = this.total - 1;
    let guess = Math.max(0, Math.min(high, n - 1));
    while (low < high) {
      const section = await this.load(guess);
      if (!section) break;
      const off = value(section) - n;
      if (off === 0) return guess;
      if (off > 0) { high = guess; low = Math.max(low, guess - off); }
      else { low = guess + 1; high = Math.max(low, Math.min(high, guess - off)); }
      guess = Math.floor((low + high) / 2);
    }
    return low;
  }

  findSection = (section) => this.find(section.ordinal, (s) => s.ordinal);
}
