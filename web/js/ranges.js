/** "3-5, 8" and the numbers it stands for. The server reads it too (core/part.py) and has the last word;
 *  here it keeps the ticks and the text in step. */

export function parse(text, count) {
  const chosen = new Set();
  for (const piece of text.split(/[,;]/).map((p) => p.trim()).filter(Boolean)) {
    const span = piece.match(/^(\d*)\s*(?:-|–|—|to)\s*(\d*)$/i);
    let [first, last] = span && (span[1] || span[2]) ? [Number(span[1] || 1), Number(span[2] || count)] : [Number(piece), Number(piece)];
    if (!Number.isInteger(first)) return null; // not clear, or still being typed
    if (span?.[1] && span[2] && first > last) [first, last] = [last, first];
    for (let n = Math.max(1, first); n <= Math.min(count, last); n++) chosen.add(n);
  }
  return chosen;
}

export function write(numbers) {
  const runs = [];
  for (const n of [...numbers].sort((a, b) => a - b)) {
    if (runs.length && n === runs.at(-1)[1] + 1) runs.at(-1)[1] = n; else runs.push([n, n]);
  }
  return runs.map(([a, b]) => (a === b ? `${a}` : `${a}-${b}`)).join(", ");
}
