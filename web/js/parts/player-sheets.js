import { h } from "../dom.js";
import { speed } from "../format.js";
import { player, SPEED } from "../player/player.js";
import { pill } from "./buttons.js";
import { ask, sheet } from "./sheet.js";

export function speedSheet() {
  const now = h("output", { class: "speed-now" });
  const pills = h("div", { class: "choices" });
  const show = () => {
    now.textContent = speed(player.speed);
    pills.replaceChildren(...[1, 1.5, 2, 2.5, 3].map((x) => pill(speed(x), player.speed === x, () => set(x))));
  };
  const set = (x) => { player.setSpeed(x); show(); pills.querySelector('[aria-pressed="true"]')?.focus(); };
  const step = (label, sign, by) => h("button", { class: "round", type: "button", "aria-label": label, onclick: () => { player.setSpeed(player.speed + by); show(); } }, sign);
  show();
  sheet("Speed", h("div", { class: "speed" }, step("Slower", "−", -SPEED.step), now, step("Faster", "+", SPEED.step)), pills);
}

const CHAPTERS = [1, 2, 3, 5];
const MINUTES = [30, 45, 60, 90];

export function sleepSheet() {
  const start = (kind, amount) => { player.setSleep(kind, amount); close(); };
  const choice = (label, go) => h("button", { class: "btn", type: "button", onclick: go }, label);
  const other = () => {
    close();
    ask("Sleep timer", { label: "Minutes", placeholder: "45", button: "Start timer", numeric: true }, (text) => {
      const minutes = parseInt(text, 10);
      if (minutes >= 1 && minutes <= 720) player.setSleep("minutes", minutes);
    });
  };
  const close = sheet("Sleep timer",
    h("p", { class: "muted" }, player.sleep.on ? `Stops after ${player.sleep.label}` : "Stop playing after"),
    h("div", { class: "grid-2" },
      CHAPTERS.map((n) => choice(n === 1 ? "1 chapter" : `${n} chapters`, () => start("chapters", n))),
      MINUTES.map((n) => choice(`${n} min`, () => start("minutes", n))),
      choice("Other time", other),
      choice("No timer", () => start(null))));
}
