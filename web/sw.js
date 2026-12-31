/* The first app (pwa/) put a worker with this name on every phone that used it, and that worker keeps
 * copies of the app and of chapters. Browsers look here for a newer one, find this, and it clears up
 * after the old one and leaves. The new app has no worker of its own. Keep this file for as long as a
 * phone might still have the old app. */
self.addEventListener("install", () => self.skipWaiting());
self.addEventListener("activate", (event) => event.waitUntil((async () => {
  for (const name of await caches.keys()) if (name.startsWith("audiobook-cache-")) await caches.delete(name);
  await self.registration.unregister();
})()));
