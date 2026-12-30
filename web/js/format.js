/** Numbers and times, written the same way everywhere. */

export const count = (n) => n.toLocaleString("en-US");

export const speed = (x) => `${Number(x.toFixed(2))}x`;

/** 3725 -> "1:02:05" */
export function clock(seconds) {
  const s = Math.max(0, Math.floor(seconds));
  const [hours, minutes, rest] = [Math.floor(s / 3600), Math.floor(s / 60) % 60, s % 60];
  const two = (n) => String(n).padStart(2, "0");
  return hours ? `${hours}:${two(minutes)}:${two(rest)}` : `${minutes}:${two(rest)}`;
}

/** Listening time at the listener's speed, in whole minutes, never 0. */
export const minutes = (seconds, rate) => Math.max(1, Math.round(seconds / rate / 60));

export const timeLeft = (duration, position, rate) => `${minutes(duration - position, rate)} min left`;
