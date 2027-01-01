/** The chapters before the one a book was started at: listed, never fetched. The line above the chapter list says how
 *  many there are, gets them after all, and hides them. */
import { act } from "../actions.js";
import * as api from "../api.js";
import { h } from "../dom.js";
import { count } from "../format.js";
import { ask } from "./sheet.js";
import { toast } from "./toast.js";

const chapters = (n) => `${count(n)} ${n === 1 ? "chapter" : "chapters"}`;

/** `which`: {chapters: "1-25, 40"}, {section_id}, or {} for all of them. */
export async function getSkipped(b, which, done) {
  const asked = ({ asked: n }) => toast(n ? `Getting ${chapters(n)}. The first ones come right away, later ones when you get near them.` : "None of those are skipped");
  if (await act(api.getSkipped(b.work_id, which), asked)) done();
}

/** `done` is called once they are in the queue. */
const askWhich = (b, done) => ask("Get skipped chapters", { label: "Which ones", placeholder: "All of them, or like 1-25, 40", button: "Get chapters", optional: true },
  (text) => getSkipped(b, text ? { chapters: text } : {}, done));

/** `got`: some were asked for. `hid`: the list is another one now. */
export function skippedLine(b, got, hid) {
  const { count: n, hidden } = b.skipped ?? {};
  if (!n) return null;
  const hide = async () => { if (await act(api.hideSkipped(b.work_id, !hidden))) hid(); };
  return h("div", { class: "skipped" }, h("span", { class: "muted" }, `${chapters(n)} skipped${hidden ? ", hidden" : ""}`),
    h("button", { class: "link", type: "button", "aria-label": "Get skipped chapters", onclick: () => askWhich(b, got) }, "Get them"),
    h("button", { class: "link", type: "button", "aria-label": `${hidden ? "Show" : "Hide"} skipped chapters`, onclick: hide }, hidden ? "Show" : "Hide"));
}
