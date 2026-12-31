/** A chapter's paragraphs, to correct. The server keeps what they were, so each can be put back. */
import { act } from "../actions.js";
import * as api from "../api.js";
import { h } from "../dom.js";
import { count } from "../format.js";
import { button } from "./buttons.js";
import { toast } from "./toast.js";

const drafts = new Map(); // section id -> Map(block id -> text), so leaving the screen by accident loses nothing
const plain = (text) => text.split(/\s+/).join(" ").trim();

/** Text goes in as text. Older browsers only know a kind of editing that takes over the look of what is pasted. */
function editable(props, text) {
  const el = h("p", { role: "textbox", "aria-multiline": "true", ...props }, text);
  try { el.contentEditable = "plaintext-only"; } catch { el.contentEditable = "true"; }
  return el;
}

/** Resolves to {text, bar}: the paragraphs, and the buttons to end with. `done(saved)` is called at the end,
 *  `again()` to take a cancel back. */
export async function textEditor(section, { title, done, again }) {
  const found = await api.paragraphs(section.id);
  const draft = drafts.get(section.id) ?? new Map();
  drafts.set(section.id, draft);
  const now = (p) => draft.get(p.block_id) ?? p.text;
  const changes = () => found.paragraphs.filter((p) => plain(now(p)) !== plain(p.text));

  const save = button("Save and narrate again", { main: true, onclick: async () => {
    const list = changes().map((p) => ({ block_id: p.block_id, was: p.text, text: now(p) }));
    if (!found.may_be_empty && list.some((c) => !plain(c.text))) { toast("A paragraph of a translation can’t be left empty"); return; }
    save.disabled = true;
    const saved = await act(api.correct(section.id, list),
      ({ changed }) => toast(changed ? "Saved. The chapter will be narrated again." : "Nothing was different"));
    if (saved) { drafts.delete(section.id); done(true); } else check();
  } });
  const check = () => { save.disabled = !changes().length; };

  const cancel = button("Cancel", { onclick: () => {
    const some = changes().length > 0;
    drafts.delete(section.id);
    if (some) toast("Your changes were dropped", { name: "Undo", go: () => { drafts.set(section.id, draft); again(); } });
    done(false);
  } });

  const row = (p, i) => {
    const words = editable({ "data-block": p.block_id, "aria-label": `Paragraph ${count(i + 1)}`, "data-empty": found.may_be_empty ? "Left out" : "Empty" }, now(p));
    const first = p.original ?? p.text;
    const back = h("button", { class: "put-back", type: "button", onclick: () => { words.textContent = first; changed(); words.focus(); } }, "Put back the original");
    const changed = () => {
      const text = plain(words.textContent);
      if (!text) words.replaceChildren(); // browsers leave a line break behind, which hides the hint
      if (text === plain(p.text)) draft.delete(p.block_id); else draft.set(p.block_id, text);
      back.hidden = text === plain(first);
      check();
    };
    words.addEventListener("input", changed);
    words.addEventListener("keydown", (e) => { if (e.key === "Enter") e.preventDefault(); }); // a paragraph stays one
    back.hidden = plain(now(p)) === plain(first);
    return h("div", { class: "editable" }, words, back);
  };

  check();
  return {
    text: [h("h1", {}, title),
      h("p", { class: "muted" }, `Change what is wrong${found.may_be_empty ? ", or empty a paragraph to leave it out" : ""}. Everybody with this book gets the corrected text.`),
      ...found.paragraphs.map(row)],
    bar: h("div", { class: "saving" }, cancel, save),
  };
}
