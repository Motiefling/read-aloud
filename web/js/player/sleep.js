/** The sleep timer: after some minutes, or at the end of some chapters. Knows nothing about audio. */
export class SleepTimer {
  #ends = 0;      // when, for minutes
  #chapters = 0;  // how many are left, for chapters

  get on() { return this.#ends > 0 || this.#chapters > 0; }

  minutes(n) { this.off(); this.#ends = Date.now() + n * 60_000; }
  chapters(n) { this.off(); this.#chapters = n; }
  off() { this.#ends = this.#chapters = 0; }

  get label() {
    if (this.#ends) return `${Math.max(1, Math.ceil((this.#ends - Date.now()) / 60_000))} min`;
    if (this.#chapters) return this.#chapters === 1 ? "1 chapter" : `${this.#chapters} chapters`;
    return "";
  }

  /** True once, when the time is up. */
  timeUp() {
    if (!this.#ends || Date.now() < this.#ends) return false;
    this.off();
    return true;
  }

  /** Call when a chapter ends. True when it was the last one to play. */
  chapterEnded() {
    if (!this.#chapters) return false;
    this.#chapters -= 1;
    return this.#chapters === 0;
  }
}
