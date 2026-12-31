/** The file half of adding a book. The server says which kinds it can read. */
import * as api from "../api.js";
import { h } from "../dom.js";
import { icon } from "./icons.js";

const NOTHING = "Choose a file";

export function byFile({ say, check }) {
  let most = Infinity;
  const name = h("span", {}, NOTHING);
  // No `accept`: phones grey out the kinds they have no name for, and MOBI is one of those.
  const input = h("input", { type: "file", "aria-label": "Book file", onchange: () => {
    name.textContent = file()?.name ?? NOTHING;
    say(tooBig() ? `This file is bigger than ${most} MB.` : "");
    check();
  } });
  const share = h("input", { type: "checkbox" });
  const hint = h("p", { class: "muted hint" });
  const file = () => input.files[0];
  const tooBig = () => Boolean(file()) && file().size > most * 1e6;

  api.uploads().then(({ extensions, max_mb: mb }) => {
    most = mb;
    const kinds = extensions.map((e) => e.slice(1).toUpperCase());
    hint.textContent = `${new Intl.ListFormat("en", { type: "disjunction" }).format(kinds)}, up to ${mb} MB.`;
    check();
  }, () => {});
  return {
    parts: [
      h("label", { class: "drop" }, input, icon("page", 26), name), hint,
      h("label", { class: "check" }, share, h("span", {}, "Share to the catalog", h("span", { class: "muted below" }, "Off means only you can see it"))),
    ],
    known: "This file was added before, so it’s on your shelf now",
    ready: () => Boolean(file()) && !tooBig(),
    add: () => api.addFile(file(), share.checked),
  };
}
