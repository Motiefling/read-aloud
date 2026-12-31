import { h } from "../dom.js";
import { clock, count, speed } from "../format.js";
import { back } from "../navigate.js";
import { button, iconButton } from "../parts/buttons.js";
import { cover } from "../parts/cover.js";
import { icon } from "../parts/icons.js";
import { follow, left, playButton, skipButton } from "../parts/player-parts.js";
import { sleepSheet, speedSheet } from "../parts/player-sheets.js";
import { waterLock } from "../parts/water-lock.js";
import { player } from "../player/player.js";
import { withPlayer } from "./with-player.js";

/** What stands where the cover is when the audio doesn't load. */
const TROUBLE = {
  unreachable: ["Can’t reach the server", "Check that Tailscale is on. If it is, the server may be down or restarting."],
  storage: ["This chapter’s audio is missing", "The server is up, but it can’t open the file. The drive with the audio may be offline."],
};

export const playerScreen = withPlayer((signal) => playerView(signal, "main"));

/** The same player as a whole screen ("main") or beside another one ("div", without the bar only a whole screen needs). */
export function playerView(signal, tag) {
  const stage = h("div", { class: "stage" });
  const title = h("h1", {});
  const place = h("p", { class: "muted" });
  const [at, rest] = [h("span", {}), h("span", {})];
  const scrub = h("input", {
    type: "range", min: 0, step: 1, "aria-label": "Position in chapter",
    oninput: () => { held = true; at.textContent = clock(scrub.value); },
    onchange: () => { held = false; player.seek(Number(scrub.value)); },
  });
  let held = false; // a finger is on the slider: don't move it away
  const tool = (name, label, onclick) => h("button", { type: "button", onclick }, icon(name), label);
  const speedText = h("span", {});
  const sleepText = h("span", {});
  const chapters = () => { location.hash = `#/book/${encodeURIComponent(player.book.work_id)}`; };

  let shown;
  follow(signal, () => {
    title.textContent = player.title;
    place.textContent = `Chapter ${count(player.number)}, ${player.book.title}`;
    speedText.textContent = speed(player.speed);
    sleepText.textContent = player.sleep.label || "Sleep timer";
    const now = `${player.book.work_id} ${player.problem}`;
    if (shown === now) return;
    shown = now;
    const [what, why] = TROUBLE[player.problem] ?? [];
    stage.replaceChildren(what
      ? h("div", { class: "trouble", role: "alert" }, h("h2", {}, what), h("p", {}, why), button("Try again", { onclick: () => player.retry() }))
      : h("button", { type: "button", "aria-label": "Open chapters", onclick: chapters }, cover(player.book, 176)));
  }, "change");
  follow(signal, () => {
    scrub.max = Math.floor(player.duration);
    if (!held) { scrub.value = player.position; at.textContent = clock(player.position); }
    scrub.setAttribute("aria-valuetext", `${clock(player.position)} of ${clock(player.duration)}`);
    rest.textContent = left();
  }, "change", "time");

  return h(tag, { class: "player" },
    h("div", { class: "hero" },
      tag === "main" && h("div", { class: "bar" }, iconButton("down", "Close player", back),
        h("div", { class: "modes" },
          h("button", { type: "button", onclick: waterLock }, icon("lock", 22), "Lock"),
          h("a", { href: "#/driving" }, icon("driving", 23), "Driving"))),
      stage),
    h("div", { class: "controls" },
      h("div", {}, title, place),
      h("div", {}, scrub, h("div", { class: "times muted" }, at, rest)),
      h("div", { class: "buttons" },
        iconButton("prev", "Previous chapter", () => player.move(-1)), skipButton(-1, 46, { class: "skip" }),
        playButton(signal, { size: 42, class: "play" }),
        skipButton(1, 46, { class: "skip" }), iconButton("next", "Next chapter", () => player.move(1))),
      h("div", { class: "tools" },
        tool("speed", speedText, speedSheet), tool("sleep", sleepText, sleepSheet),
        tool("text", "Read along", () => { if (location.hash === "#/read") back(); else location.hash = "#/read"; }), tool("chapters", "Chapters", chapters))));
}
