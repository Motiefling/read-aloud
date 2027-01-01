/** Notes on a book or one of its chapters: the person's own, and the ones others share. */
import { act } from "../actions.js";
import * as api from "../api.js";
import { nameOf } from "../chapters.js";
import { h } from "../dom.js";
import { count } from "../format.js";
import { button, pill } from "../parts/buttons.js";
import { heading } from "../parts/heading.js";
import { loading, problem } from "../parts/notice.js";
import { toast } from "../parts/toast.js";
import { player } from "../player/player.js";

const drafts = new Map(); // work id -> text not saved yet, so leaving the page doesn't lose it
const about = (number, names) => (number === null ? "The whole book" : names.get(number) ?? `Chapter ${count(number)}`);

/** The address can name a chapter, for a note about that one. */
export function notes({ args: [workId, asked], signal }) {
  const body = h("div", { class: "notes-body" }, loading("Loading the notes"));

  async function load() {
    try {
      const [b, found] = await Promise.all([api.book(workId), api.notes(workId)]);
      if (signal.aborted) return;
      const here = player.book?.work_id === workId ? player.section.number : b.progress?.number;
      const numbers = [...new Set([asked ? Number(asked) : here, ...found.map((note) => note.chapter_number)])].filter((n) => n != null);
      const names = new Map((numbers.length ? await api.chapterNames(workId, numbers) : []).map((x) => [x.number, nameOf(x)]));
      if (signal.aborted) return;
      const list = h("ul", {}, found.map((note) => item(note, workId, names, load)));
      const start = {
        chapter_number: asked ? Number(asked) : null, chapter: asked ? Number(asked) : here ?? null,
        names, title: "", body: drafts.get(workId) ?? "", shared: false,
      };
      const write = editor(start, {
        label: "New note", name: "Save note", typing: (text) => drafts.set(workId, text),
        save: async (note) => {
          if (!await act(api.addNote(workId, note), "Note saved")) return;
          drafts.delete(workId);
          load();
        },
      });
      body.replaceChildren(h("p", { class: "muted" }, b.title), write, list);
    } catch (error) {
      if (!signal.aborted) body.replaceChildren(problem(error, load));
    }
  }

  load();
  return h("main", { class: "screen notes" }, heading("Notes"), body);
}

/** `note.chapter` is the chapter offered beside the whole book. Only a note that has a title shows the box for it:
 *  the current app makes those. */
function editor(note, { label, name, save, cancel, typing }) {
  let number = note.chapter_number;
  const text = h("textarea", { rows: 4, required: true, maxlength: 20000, placeholder: "Who’s who, theories, where you got lost", oninput: () => typing?.(text.value) });
  text.value = note.body;
  if (note.title) text.required = false;
  const title = note.title && h("input", { value: note.title, maxlength: 100 });
  const shared = h("input", { type: "checkbox", checked: note.shared });
  const choice = h("div", { class: "choices start", role: "group", "aria-label": "What the note is about" });
  const show = () => choice.replaceChildren(...[null, ...(note.chapter === null ? [] : [note.chapter])].map((n) =>
    pill(about(n, note.names), n === number, () => { number = n; show(); })));
  show();
  const submit = h("button", { class: "btn main" }, name);
  return h("form", {
    class: "note-form",
    onsubmit: async (e) => {
      e.preventDefault();
      submit.disabled = true;
      await save({ chapter_number: number, title: title ? title.value : "", body: text.value, shared: shared.checked });
      submit.disabled = false;
    },
  }, title && h("label", {}, "Title", title), h("label", {}, label, text), choice,
  h("label", { class: "check" }, shared, "Everybody can read it"),
  h("div", { class: "row" }, cancel && button("Cancel", { onclick: cancel }), submit));
}

function item(note, workId, names, reload) {
  const el = h("li", {});
  const { chapter_number, title, body, shared } = note;
  const from = note.mine ? shared && "shared" : `from ${note.author.split("@")[0]}`;
  const read = () => el.replaceChildren(...[
    h("p", { class: "muted" }, [about(chapter_number, names), from].filter(Boolean).join(", ")),
    title && h("h2", {}, title), body && h("p", { class: "words" }, body),
    note.mine && h("div", { class: "tools" },
      h("button", { class: "word", type: "button", onclick: edit }, "Edit"),
      h("button", { class: "word", type: "button", onclick: remove }, "Delete")),
  ].filter(Boolean));
  const edit = () => {
    el.replaceChildren(editor({ ...note, chapter: chapter_number, names }, {
      label: "Note", name: "Save", cancel: () => { read(); el.querySelector("button").focus(); },
      save: async (changed) => { if (await act(api.changeNote(note.id, changed), "Note saved")) reload(); },
    }));
    el.querySelector("textarea").focus();
  };
  const remove = async () => {
    if (!await act(api.deleteNote(note.id))) return;
    el.remove();
    const undo = async () => { if (await act(api.addNote(workId, { chapter_number, title, body, shared }), "The note is back")) reload(); };
    toast("Note deleted", { name: "Undo", go: undo });
  };
  read();
  return el;
}
