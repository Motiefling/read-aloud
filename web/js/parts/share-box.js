/** The box for books that start out private. Resolves to the line to show and whether it is ticked. */
import { h } from "../dom.js";

export function shareBox() {
  const box = h("input", { type: "checkbox" });
  const line = h("label", { class: "check" }, box, h("span", {}, "Share to the catalog", h("span", { class: "muted below" }, "Off means only you can see it")));
  return { line, ticked: () => box.checked };
}
