/** Keeps the screen on until `signal` fires. The phone drops this whenever the app is hidden, so ask again after. */
export function keepAwake(signal) {
  if (!navigator.wakeLock) return;
  let held;
  const hold = () => {
    if (document.visibilityState !== "visible" || signal.aborted) return;
    navigator.wakeLock.request("screen").then((lock) => {
      if (signal.aborted) lock.release(); else held = lock;
    }, () => {}); // refused, for example on a low battery
  };
  document.addEventListener("visibilitychange", hold, { signal });
  signal.addEventListener("abort", () => held?.release().catch(() => {}));
  hold();
}
