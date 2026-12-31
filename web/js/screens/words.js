/** Word fixes: words to swap before a chapter is translated or narrated. Everybody shares them. */
import { act, inTurn } from "../actions.js";
import * as api from "../api.js";
import { h } from "../dom.js";
import { button, pill } from "../parts/buttons.js";
import { heading } from "../parts/heading.js";
import { loading, problem } from "../parts/notice.js";
import { toast } from "../parts/toast.js";

const KINDS = {
  pre: { name: "Translation", help: "Swaps words in the original text before it is translated. Good for names that keep changing." },
  post: { name: "Pronunciation", help: "Swaps words in the English text just before it is narrated. Spell them the way they should sound." },
};

const next = inTurn(); // one save at a time, each compared with what the last one left

/** With a book: its fixes and the ones for every book. Without: only those. */
export function words({ args: [workId], signal }) {
  let kind = "pre";
  let view = new AbortController(); // ends when the other kind is shown, or with the screen
  const about = h("p", { class: "muted" }, workId ? "" : "These work in every book. Fixes for one book are in that book’s menu.");
  const kinds = h("div", { class: "pills", role: "group", "aria-label": "Kind of fix" });
  const help = h("p", {});
  const list = h("div", { class: "fixes" });
  let translated = true; // a book that is in English already has nothing to swap before translating
  if (workId) api.work(workId).then((b) => {
    about.textContent = `For ${b.title}`;
    translated = b.source_lang !== b.target_lang;
    if (!translated && !signal.aborted) show("post");
  }, () => {});

  async function show(to) {
    kind = to;
    view.abort();
    view = new AbortController();
    const mine = view.signal;
    kinds.replaceChildren(...Object.entries(KINDS).filter(([k]) => translated || k === "post").map(([k, { name }]) => pill(name, k === kind, () => k !== kind && show(k))));
    help.textContent = KINDS[kind].help;
    list.replaceChildren(loading("Loading the fixes"));
    try {
      await next(() => {}); // what was typed last may still be on its way
      if (mine.aborted) return;
      const fixes = await api.fixes(workId, kind);
      if (mine.aborted) return;
      const place = { workId, kind, signal: mine, again: () => { if (!mine.aborted) show(kind); } };
      const cards = h("div", { class: "fixes" }, fixes.map((fix) => saved(fix, place)));
      const add = button("Add a fix", { onclick: () => { cards.append(draft(place, add)); add.hidden = true; } });
      list.replaceChildren(...[
        !fixes.length && h("p", { class: "muted" }, "No fixes yet."), cards, add,
        h("p", { class: "muted" }, "Changes save by themselves. To delete a fix, clear its Find box."),
        h("p", { class: "muted" }, `Fixes count for everybody, in chapters made from now on. For an older chapter, choose “${translated ? "Translate and narrate" : "Narrate"} again” in its menu.`),
      ].filter(Boolean));
    } catch (error) {
      if (!mine.aborted) list.replaceChildren(problem(error, () => show(kind)));
    }
  }

  signal.addEventListener("abort", () => view.abort());
  show(kind);
  return h("main", { class: "screen words" }, heading("Word fixes"), about, kinds, help, list);
}

/** The three things a fix has. The box for every book is only there when there is a choice. */
function boxes(fix, { workId, kind }) {
  const box = (value) => h("input", { value, autocapitalize: "off", autocomplete: "off", spellcheck: "false" });
  const [find, use] = [box(fix.find_text), box(fix.replace_text)];
  const every = h("input", { type: "checkbox", checked: fix.is_global });
  const parts = [
    h("div", { class: "swap" }, h("label", {}, kind === "pre" ? "Find in the original" : "Find", find), h("label", {}, "Use instead", use)),
    workId && h("label", { class: "check" }, every, "Use in every book"),
  ];
  const values = () => ({ find_text: find.value.trim(), replace_text: use.value.trim(), is_global: every.checked });
  return { find, every, parts, values };
}

/** A fix the server has. It saves itself when a box is left, and when the page is. */
function saved(fix, place) {
  const { kind, workId, signal, again } = place;
  const { find, every, parts, values } = boxes(fix, place);
  const card = h("div", { class: "fix", onchange: () => save() }, parts);
  const save = () => next(change);

  async function change() {
    if (!fix) return;
    const now = values();
    if (!now.find_text) return remove();
    if (["find_text", "replace_text", "is_global"].every((k) => now[k] === fix[k])) return;
    const keepHere = fix.is_global && !now.is_global; // the server can’t narrow a fix, so this book gets its own
    const worked = await act(keepHere ? narrow(now) : api.changeFix(kind, fix.id, now), (answer) => { fix = answer; toast("Saved"); });
    if (!worked) every.checked = fix.is_global;
  }

  async function narrow(now) {
    const own = await api.addFix(workId, kind, now);
    try {
      await api.deleteFix(kind, fix.id);
    } catch (error) {
      await api.deleteFix(kind, own.id).catch(again); // take it back, or show what the server has now
      throw error;
    }
    return own;
  }

  async function remove() {
    const gone = fix;
    if (!await act(api.deleteFix(kind, gone.id))) { find.value = gone.find_text; return; }
    fix = null;
    const near = card.nextElementSibling ?? card.previousElementSibling;
    const here = card.contains(document.activeElement);
    card.remove();
    if (here) near?.querySelector("input")?.focus();
    const undo = async () => { if (await act(api.addFix(workId, kind, gone), "The fix is back")) again(); };
    toast(`Deleted the fix for ${gone.find_text}`, { name: "Undo", go: undo });
  }

  signal.addEventListener("abort", save);
  return card;
}

/** A new fix. It waits for its button: half a fix would cut a word out of the book. */
function draft(place, add) {
  const { find, parts, values } = boxes({ find_text: "", replace_text: "", is_global: false }, place);
  const close = () => { form.remove(); add.hidden = false; };
  const form = h("form", {
    class: "fix",
    onsubmit: async (e) => {
      e.preventDefault();
      const fix = values();
      if (!fix.find_text) { find.focus(); return; }
      const save = form.querySelector(".main");
      save.disabled = true;
      if (await act(api.addFix(place.workId, place.kind, { ...fix, is_global: !place.workId || fix.is_global }), "Fix added")) place.again();
      else save.disabled = false;
    },
  }, parts, h("div", { class: "row" }, button("Cancel", { onclick: () => { close(); add.focus(); } }), h("button", { class: "btn main" }, "Save fix")));
  setTimeout(() => find.focus());
  return form;
}
