/** The voices to choose from, by language, with their samples. Voices somebody made can be imported and removed here. */
import { act, inTurn } from "../actions.js";
import * as api from "../api.js";
import { h } from "../dom.js";
import { player } from "../player/player.js";
import { button, iconButton } from "./buttons.js";
import { icon } from "./icons.js";
import { importVoice } from "./import-voice.js";
import { menu, sheet } from "./sheet.js";
import { toast } from "./toast.js";

const WOMEN_MEN = [["Female", "Women"], ["Male", "Men"]];
const LOOK_AGAIN_MS = 3000;
const WAITING = {
  paused: "Waiting for its sample: the worker is paused by gaming mode",
  offline: "Waiting for its sample: the worker on the PC isn’t running",
  unknown: "Waiting for its sample: the worker on the PC isn’t running",
};

const ready = (voice) => (voice.state ?? "ready") === "ready";

/** [[language, its voices]], in the order they come in. Voices somebody made have none. */
function byLanguage(voices) {
  const out = new Map();
  for (const v of voices) out.set(v.language, [...(out.get(v.language) ?? []), v]);
  return [...out];
}

export function voiceList({ current_voice: now, voices }, signal) {
  const next = inTurn();
  const sample = new Audio();
  const languages = h("div", { class: "languages" });
  let heard; // the voice whose sample plays
  let worker; // what it is doing, once a sample is waited for
  let timer;
  let shows = []; // how each part of the list says what is the case now

  const show = () => shows.forEach((say) => say());
  const stop = () => { sample.pause(); heard = null; show(); };
  const hear = (voice) => {
    if (heard === voice.id) { stop(); return; }
    player.pause();
    heard = voice.id;
    sample.src = api.voicePreview(voice.id);
    show();
    sample.play().catch((error) => {
      if (error.name === "AbortError" || heard !== voice.id) return; // another one was tapped
      stop();
      toast(`${voice.full_name}’s sample didn’t load`);
    });
  };
  const pick = (voice) => next(async () => {
    const before = now;
    if (await act(api.chooseVoice(voice.id))) {
      now = voice.id;
      const old = voices.find((v) => v.id === before);
      toast(`${voice.full_name} will read the books you add`, old && old.id !== voice.id && { name: "Undo", go: () => pick(old) });
    }
    show();
  });

  const remove = (voice) => {
    const close = sheet(`Remove ${voice.name}?`,
      h("p", {}, "Nobody can choose it any more. Books it has narrated keep it, and you can import its file again."),
      h("div", { class: "grid-2" }, button("Keep it", { onclick: () => close() }), button("Remove", { main: true, onclick: async () => {
        close();
        if (await act(api.removeVoice(voice.id), `${voice.name} is removed`)) refresh();
      } })));
  };
  const about = (voice) => (ready(voice) ? voice.about
    : voice.state === "failed" ? `Its sample couldn’t be recorded: ${voice.problem}. Import it again to try once more.`
      : WAITING[worker] ?? "Its sample is being recorded");

  const row = (voice) => {
    const radio = h("input", { type: "radio", name: "voice", "aria-label": voice.full_name, disabled: !ready(voice), onchange: () => pick(voice) });
    const listen = h("button", { class: "listen", type: "button", disabled: !ready(voice), onclick: () => hear(voice) });
    const words = h("span", { class: "muted" });
    shows.push(() => {
      radio.checked = voice.id === now;
      const on = voice.id === heard;
      listen.setAttribute("aria-label", on ? `Stop ${voice.full_name}` : `Hear ${voice.full_name}`);
      listen.replaceChildren(icon(on ? "pause" : "play", 20));
      const text = about(voice) ?? "";
      if (words.textContent !== text) words.textContent = text;
    });
    return h("li", {}, listen, h("label", {}, h("span", {}, h("b", {}, voice.name), (voice.about || !ready(voice)) && words), radio),
      voice.state && iconButton("more", `More for ${voice.name}`, () => menu(voice.name, [{ name: "Remove this voice", danger: true, go: () => remove(voice) }])));
  };
  const section = ([language, members]) => {
    const says = h("span", { class: "muted" });
    const kinds = WOMEN_MEN.map(([gender, title]) => [title, members.filter((v) => v.gender === gender)]).filter(([, some]) => some.length);
    shows.push(() => {
      const yours = members.find((v) => v.id === now);
      says.textContent = (members.length === 1 ? "1 voice" : `${members.length} voices`) + (yours ? `, yours is ${yours.name}` : "");
    });
    return h("details", { class: "fold", "data-language": language ?? "own", open: members.some((v) => v.id === now) },
      h("summary", {}, h("span", { class: "name" }, language ?? "Your own voices"), says),
      kinds.length ? kinds.flatMap(([title, some]) => [h("h3", {}, title), h("ul", { class: "voices", "aria-label": `${title}, ${language}` }, some.map(row))])
        : h("ul", { class: "voices" }, members.map(row)));
  };

  /** Draws the list again. Sections stay as open as they were. */
  const draw = (open) => {
    const before = new Map([...languages.children].map((el) => [el.dataset.language, el.open]));
    shows = [];
    languages.replaceChildren(...byLanguage(voices).map(section));
    for (const el of languages.children) el.open = el.dataset.language === open || (before.get(el.dataset.language) ?? el.open);
    show();
    clearTimeout(timer);
    if (voices.some((v) => v.state === "waiting") && !signal.aborted) timer = setTimeout(refresh, LOOK_AGAIN_MS);
  };
  /** Gets the list again, and draws it only if it is another one: somebody may be in the middle of it. */
  const refresh = async (open) => {
    clearTimeout(timer);
    try {
      const [found, { state }] = await Promise.all([api.voices(), api.worker()]);
      if (signal.aborted) return;
      worker = state;
      const old = JSON.stringify(voices);
      const arrived = found.voices.filter((v) => v.state === "ready" && voices.some((o) => o.id === v.id && o.state === "waiting"));
      voices = found.voices;
      if (open || JSON.stringify(voices) !== old) { draw(open); arrived.forEach((v) => toast(`${v.name} is ready`)); return; }
    } catch { /* asked again below */ }
    show();
    if (!signal.aborted && voices.some((v) => v.state === "waiting")) timer = setTimeout(refresh, LOOK_AGAIN_MS);
  };

  sample.addEventListener("ended", stop);
  signal.addEventListener("abort", () => { clearTimeout(timer); stop(); });
  draw();
  if (voices.some((v) => v.state === "waiting")) refresh();
  return [
    h("p", { class: "muted" }, "It narrates the books you add from now on. A book that has started keeps its voice; its menu has “Voice”, to hear it in another one. The voices of other languages read English with their accent."),
    h("div", {}, button("Import voice", { icon: "add", onclick: () => importVoice(() => refresh("own")) })),
    languages,
  ];
}
