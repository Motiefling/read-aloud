/** Numbers and times, written the same way everywhere. */

export const count = (n) => n.toLocaleString("en-US");

export const speed = (x) => `${Number(x.toFixed(2))}x`;

/** Listening time left in a chapter, at the listener's speed. */
export function timeLeft(duration, position, rate) {
  const minutes = Math.max(1, Math.round((duration - position) / rate / 60));
  return `${minutes} min left`;
}
