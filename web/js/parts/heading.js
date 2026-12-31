import { h } from "../dom.js";
import { back } from "../navigate.js";
import { iconButton } from "./buttons.js";

/** The top of a page that is opened from another one. */
export const heading = (title) => h("div", { class: "heading" }, iconButton("back", "Back", back), h("h1", {}, title));
