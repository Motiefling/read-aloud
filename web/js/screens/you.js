/** The person's own settings, and gaming mode, which counts for everybody. */
import { act, inTurn } from "../actions.js";
import * as api from "../api.js";
import { h } from "../dom.js";
import { speed } from "../format.js";
import { pill } from "../parts/buttons.js";
import { icon } from "../parts/icons.js";
import { loading, problem } from "../parts/notice.js";
import { follow } from "../parts/player-parts.js";
import { toast } from "../parts/toast.js";
import { nearestSpeed, player, SPEED } from "../player/player.js";
import { choose, chosen } from "../theme.js";

const THEMES = [[null, "Same as this device"], ["light", "Light"], ["dark", "Dark"]];
const GAMING = {
  auto: ["Automatic", "Translating and narrating pause by themselves when a game or another program needs the graphics card."],
  on: ["On", "Translating and narrating are paused until you turn this off."],
  off: ["Off", "Translating and narrating never make way for a game."],
};

export function you({ signal }) {
  const rest = h("div", { class: "group" }, loading("Loading your settings"));
  async function load() {
    try {
      const [me, voices, gaming] = await Promise.all([api.me(), api.voices(), api.gaming()]);
      if (signal.aborted) return;
      rest.replaceChildren(usualSpeed(me.settings.playback_speed, signal), gamingMode(gaming), voiceList(voices, signal));
    } catch (error) {
      if (!signal.aborted) rest.replaceChildren(problem(error, load));
    }
  }
  load();
  return h("main", { class: "screen you" }, h("h1", {}, "You"),
    group("Appearance", choices("Appearance", THEMES, chosen, choose)),
    h("a", { class: "go", href: "#/words" }, h("span", {}, h("b", {}, "Word fixes"), h("span", { class: "muted" }, "Names, terms and pronunciation")), icon("forward", 22)),
    rest);
}

const group = (title, ...content) => h("section", {}, h("h2", {}, title), ...content);

/** Buttons of which one is on: [[value, name]]. `pick` may refuse by resolving to false. */
function choices(label, options, now, pick) {
  const el = h("div", { class: "choices start", role: "group", "aria-label": label });
  const show = () => el.replaceChildren(...options.map(([value, name]) => pill(name, value === now(), async () => {
    await pick(value);
    show();
    el.children[options.findIndex(([v]) => v === now())]?.focus();
  })));
  show();
  return el;
}

function usualSpeed(saved, signal) {
  player.usualSpeed ??= saved ?? SPEED.usual;
  const now = h("span", { class: "speed-now", role: "status" });
  let timer;
  const change = (by) => () => {
    player.usualSpeed = nearestSpeed(player.usualSpeed + by);
    show();
    clearTimeout(timer);
    timer = setTimeout(() => act(api.saveSetting("playback_speed", player.usualSpeed)), 500);
  };
  const step = (sign, label, by) => h("button", { class: "round", type: "button", "aria-label": label, onclick: change(by) }, sign);
  const show = () => { now.textContent = speed(player.usualSpeed); };
  follow(signal, show, "change"); // the player beside this page changes it too
  return group("Speed for new books", h("div", { class: "speed" }, step("−", "Slower", -SPEED.step), now, step("+", "Faster", SPEED.step)),
    h("p", { class: "muted" }, "A book you have started keeps its own speed. Changing the speed in the player changes this one too."));
}

function gamingMode(setting) {
  const next = inTurn();
  const why = h("p", { class: "muted" }, GAMING[setting][1]);
  const pick = (to) => next(() => act(api.setGaming(to), () => { setting = to; why.textContent = GAMING[to][1]; }));
  return group("Gaming mode", choices("Gaming mode", Object.entries(GAMING).map(([value, [name]]) => [value, name]), () => setting, pick), why);
}

const WOMEN_MEN = [["Female", "Women"], ["Male", "Men"]];

/** [[language, its voices]], in the order they come in. Voices somebody made have none. */
function byLanguage(voices) {
  const out = new Map();
  for (const v of voices) out.set(v.language, [...(out.get(v.language) ?? []), v]);
  return [...out];
}

function voiceList({ current_voice: now, voices }, signal) {
  const next = inTurn();
  const sample = new Audio();
  let heard; // the voice whose sample plays
  const rows = new Map();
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
      toast(`${voice.full_name} will read the books you add`, old && old !== voice && { name: "Undo", go: () => pick(old) });
    }
    show();
  });
  const row = (voice) => {
    const radio = h("input", { type: "radio", name: "voice", "aria-label": voice.full_name, onchange: () => pick(voice) });
    const listen = h("button", { class: "listen", type: "button", onclick: () => hear(voice) });
    rows.set(voice.id, { radio, listen, voice });
    return h("li", {}, listen, h("label", {}, h("span", {}, h("b", {}, voice.name),
      voice.about && h("span", { class: "muted" }, voice.about)), radio));
  };
  const lists = byLanguage(voices).map(([language, members]) => {
    const says = h("span", { class: "muted" });
    const kinds = WOMEN_MEN.map(([gender, title]) => [title, members.filter((v) => v.gender === gender)]).filter(([, some]) => some.length);
    const el = h("details", { class: "fold", open: members.some((v) => v.id === now) },
      h("summary", {}, h("span", { class: "name" }, language ?? "Your own voices"), says),
      kinds.length ? kinds.flatMap(([title, some]) => [h("h3", {}, title), h("ul", { class: "voices", "aria-label": `${title}, ${language}` }, some.map(row))])
        : h("ul", { class: "voices" }, members.map(row)));
    return { el, show() {
      const yours = members.find((v) => v.id === now);
      says.textContent = (members.length === 1 ? "1 voice" : `${members.length} voices`) + (yours ? `, yours is ${yours.name}` : "");
    } };
  });
  const show = () => {
    lists.forEach((list) => list.show());
    rows.forEach(({ radio, listen, voice }) => {
      radio.checked = voice.id === now;
      const on = voice.id === heard;
      listen.setAttribute("aria-label", on ? `Stop ${voice.full_name}` : `Hear ${voice.full_name}`);
      listen.replaceChildren(icon(on ? "pause" : "play", 20));
    });
  };
  sample.addEventListener("ended", stop);
  signal.addEventListener("abort", stop);
  show();
  return group("Voice", h("p", { class: "muted" }, "It narrates the books you add from now on. A book that has started keeps its voice; its menu has “Voice”, to hear it in another one. The voices of other languages read English with their accent."),
    h("div", { class: "languages" }, lists.map(({ el }) => el)));
}
