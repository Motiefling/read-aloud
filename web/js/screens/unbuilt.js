import { h } from "../dom.js";
import { button } from "../parts/buttons.js";
import { notice } from "../parts/notice.js";

/** Stands in for a screen until it exists. Delete this file when the last one is built. */
export const unbuilt = (name) => () => h("main", { class: "screen" },
  notice(`${name} isn’t built yet`, "Use the current app for this one.", button("Back to your shelf", { href: "#/shelf" })));
