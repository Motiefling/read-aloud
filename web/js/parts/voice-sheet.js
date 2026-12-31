/** The voices one book is narrated in: which one to hear, and asking for another. */
import { act, explain } from "../actions.js";
import * as api from "../api.js";
import { h } from "../dom.js";
import { count, longTime } from "../format.js";
import { player } from "../player/player.js";
import { button } from "./buttons.js";
import { loading } from "./notice.js";
import { sheet } from "./sheet.js";
import { toast } from "./toast.js";

const chapters = (n) => (n === 1 ? "1 chapter" : `${count(n)} chapters`);
const length = ({ missing_s: s }) => (s ? `, about ${longTime(s)} of audio` : "");

function state({ ready, waiting, missing }) {
  const all = ready + waiting + missing;
  if (!all) return "Used once there are chapters to narrate";
  return ready === all ? `${chapters(all)} ready` : `${count(ready)} of ${chapters(all)} ready${waiting ? ", the rest are waiting" : ""}`;
}

/** `changed` is called when the book page shows something old. */
export async function voiceSheet(b, changed) {
  const body = h("div", { class: "book-voices" }, loading("Looking up the voices"));
  sheet("Voice for this book", body);
  const fill = (...parts) => body.replaceChildren(...parts.filter(Boolean));
  let names = new Map();
  const nameOf = (n) => names.get(n.voice) ?? n.voice;

  const pick = async (n) => {
    const playing = player.book?.work_id === b.work_id;
    let answer;
    const done = await act(playing ? player.changeNarration(async () => { answer = await api.chooseNarration(b.work_id, n.id); })
      : api.chooseNarration(b.work_id, n.id).then((x) => { answer = x; }));
    if (answer) { show(answer); changed(); } else list();
    if (done) toast(playing && !player.book ? `${nameOf(n)} hasn’t narrated your chapter yet` : `You hear ${nameOf(n)} in this book now`);
  };

  const narrate = async (n) => {
    if (await act(api.askForNarration(b.work_id, n.isNew ? null : n.id), show)) { toast(`${nameOf(n)} is in the queue`); changed(); }
  };

  const confirm = (n) => {
    body.replaceChildren(
      h("p", {}, `${nameOf(n)} would narrate ${chapters(n.missing)}${length(n)}. The worker has to make all of it, and other books wait longer meanwhile.`),
      h("p", { class: "muted" }, "The versions this book has already stay, and everybody can choose between them."),
      h("div", { class: "grid-2" }, button("Not now", { onclick: list }), button("Narrate", { main: true, onclick: () => narrate(n) })));
    body.querySelector(".main").focus();
  };

  const stop = async (n) => { if (await act(api.stopNarration(b.work_id, n.id), `${nameOf(n)} stops here. Finished chapters stay.`)) { list(); changed(); } };

  const show = ({ narrations, yours }) => {
    const known = narrations.some((n) => n.id === yours.id);
    fill(
      h("ul", { class: "voices" }, narrations.map((n) => h("li", {}, h("label", {},
        h("span", {}, h("b", {}, nameOf(n)), h("span", { class: "muted" }, state(n))),
        h("input", { type: "radio", name: "narration", checked: n.heard, onchange: () => pick(n) }))))),
      ...narrations.flatMap((n) => [
        n.missing > 0 && button(`Narrate the rest in ${nameOf(n)}`, { onclick: () => confirm(n) }),
        n.waiting > 0 && !n.in_use && button(`Stop narrating in ${nameOf(n)}`, { onclick: () => stop(n) }),
      ]),
      !known && yours.missing > 0 && button(`Narrate it in ${nameOf(yours)}, your voice`, { onclick: () => confirm({ ...yours, isNew: true }) }),
      h("p", { class: "muted" }, known ? "To add another voice, choose it under You first." : "Your voice is the one chosen under You."));
  };

  async function list() {
    try {
      const [answer, { voices }] = await Promise.all([api.narrations(b.work_id), api.voices()]);
      names = new Map(voices.map((v) => [v.id, v.name]));
      show(answer);
    } catch (error) { body.replaceChildren(h("p", { role: "alert" }, explain(error)), button("Try again", { onclick: list })); }
  }
  await list();
}
