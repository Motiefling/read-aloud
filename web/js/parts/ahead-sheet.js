/** How many chapters of a book are kept ready ahead of the caller. */
import { act, explain } from "../actions.js";
import * as api from "../api.js";
import { h } from "../dom.js";
import { count } from "../format.js";
import { button } from "./buttons.js";
import { loading } from "./notice.js";
import { sheet } from "./sheet.js";
import { toast } from "./toast.js";

/** What applies to the caller now, as setAhead() takes it. A book in the queue that nobody chose anything for is made to the end. */
function chosen({ in_queue: queued, paused, for_others: forOthers, ahead }) {
  if (!queued || paused || ahead?.paused || (!ahead && forOthers)) return "none";
  return ahead?.keep ?? "whole";
}

function about(now, choice) {
  const { ahead, to_do: toDo, for_others: forOthers } = now;
  if (choice === "none") return forOthers ? "Chapters are made for somebody else who is listening." : "Nothing is made now. What is ready stays.";
  if (choice === "whole") return "It is made to the end. The next chapters of everybody’s other books go first.";
  return `${count(ahead.ready)} ready ahead of you${toDo ? `, ${count(toDo)} to make` : ""}. More are made once you have listened to about half.`;
}

/** `changed` is called when the caller's shelf changed, so that the book page can show it. */
export async function aheadSheet(b, changed) {
  const body = h("div", { class: "book-voices" }, loading("Looking it up"));
  sheet("Chapters ready ahead", body);

  const pick = async (value) => {
    if (await act(api.setAhead(b.work_id, value), show)) { if (!b.on_shelf) changed(); } else list();
  };
  const more = (n) => act(api.getMoreReady(b.work_id), (now) => { show(now); toast(`${n} more are on their way`); });

  const show = (now) => {
    const choice = chosen(now);
    const options = [...now.choices.map((n) => [n, `${n} chapters`]), ["whole", "The whole book"], ["none", "None for now"]];
    const focused = body.contains(document.activeElement);
    body.replaceChildren(...[
      h("ul", { class: "voices" }, options.map(([value, name]) => h("li", {}, h("label", {}, h("b", {}, name),
        h("input", { type: "radio", name: "ahead", checked: value === choice, onchange: () => pick(value) }))))),
      h("p", { class: "muted", role: "status" }, about(now, choice)),
      Number.isInteger(choice) && button(`Get ${choice} more now`, { onclick: () => more(choice) }),
    ].filter(Boolean));
    if (focused) body.querySelector("input:checked")?.focus();
  };

  async function list() {
    try { show(await api.ahead(b.work_id)); } catch (error) {
      body.replaceChildren(h("p", { role: "alert" }, explain(error)), button("Try again", { onclick: list }));
    }
  }
  await list();
}
