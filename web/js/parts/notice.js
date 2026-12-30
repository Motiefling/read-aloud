import { h } from "../dom.js";
import { button } from "./buttons.js";

/** A screen with nothing to show: what happened, and what to do about it. */
export function notice(title, text, ...actions) {
  return h("div", { class: "notice" }, h("h2", {}, title), h("p", {}, text),
    actions.length > 0 && h("div", { class: "actions" }, actions));
}

const PROBLEMS = {
  unreachable: ["Can’t reach the server", "Check that Tailscale is on. If it is, the server may be down or restarting."],
  login: ["The server doesn’t know who you are", "Open the app at its Tailscale address, with Tailscale signed in on this device."],
  server: ["The server ran into a problem", "Your books and your place in them are safe. Try again in a moment."],
};

/** The same words for the same problem on every screen. Takes whatever api.js threw. */
export function problem(error, retry) {
  if (!error.kind) console.error(error);
  const [title, text] = PROBLEMS[error.kind] ?? ["This screen didn’t load", "Something in the app went wrong. Try again."];
  const el = notice(title, text, button("Try again", { main: true, onclick: retry }));
  el.setAttribute("role", "alert");
  if (error.detail && error.kind === "server") el.querySelector("p").after(h("p", { class: "muted" }, `The server said: ${error.detail}`));
  return el;
}

/** Stays invisible for a moment, so quick loads don’t flash it. */
export const loading = (text) => h("p", { class: "loading", role: "status" }, text);
