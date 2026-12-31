import { h, s } from "../dom.js";

const CLOTHS = 7;

/** The same book always gets the same cloth. */
function cloth(id) {
  let sum = 0;
  for (const ch of id) sum = (sum * 31 + ch.codePointAt(0)) >>> 0;
  return `var(--cloth-${(sum % CLOTHS) + 1})`;
}

/** The picture from the book's site. Until it has loaded, or if it can't, the stitched cover shows.
 *  Otherwise: a stitched book with its original title on the slip, or the English one when there is no original. */
export function cover(book, width) {
  const zh = Boolean(book.source_lang?.startsWith("zh") && book.original_title);
  const words = zh ? book.original_title : book.title;
  // Four Chinese characters fill the slip at full size; longer titles shrink, then get cut off.
  const fit = zh ? Math.max(0.55, Math.min(1, 6 / words.length)) : 0.68;
  return h("span", { class: "cover", "aria-hidden": "true", style: { "--w": `${width}px`, "--cloth": cloth(book.work_id) } },
    s("svg", { viewBox: "0 0 100 142" }, s("path", { d: "M91 0V142M91 14H100M91 52H100M91 90H100M91 128H100" })),
    h("span", { class: "slip", lang: zh ? book.source_lang : undefined, style: { "--fit": String(fit) } }, words),
    book.cover_url && h("img", { src: book.cover_url, alt: "", loading: "lazy", decoding: "async", onerror: (e) => e.target.remove() }));
}
