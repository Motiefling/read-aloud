/** The person's own settings, and gaming mode, which counts for everybody. */
import { act, inTurn } from "../actions.js";
import * as api from "../api.js";
import { h } from "../dom.js";
import { speed } from "../format.js";
import { pill } from "../parts/buttons.js";
import { icon } from "../parts/icons.js";
import { loading, problem } from "../parts/notice.js";
import { follow } from "../parts/player-parts.js";
import { voiceList } from "../parts/voice-list.js";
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
      rest.replaceChildren(usualSpeed(me.settings.playback_speed, signal), gamingMode(gaming), group("Voice", voiceList(voices, signal)));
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
