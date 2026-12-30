/** Light or dark: what the person picked under You, otherwise what the phone is set to. */

const KEY = "read-aloud.theme";
const system = window.matchMedia("(prefers-color-scheme: dark)");

export const chosen = () => localStorage.getItem(KEY); // "light", "dark" or null

export function choose(theme) {
  if (theme) localStorage.setItem(KEY, theme);
  else localStorage.removeItem(KEY);
  apply();
}

export function apply() {
  const root = document.documentElement;
  root.dataset.theme = chosen() ?? (system.matches ? "dark" : "light");
  const bg = getComputedStyle(root).getPropertyValue("--bg").trim();
  document.querySelector('meta[name="theme-color"]')?.setAttribute("content", bg);
}

system.addEventListener("change", apply);
