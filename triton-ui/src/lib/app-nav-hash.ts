/** Client-side hash navigation (zone + optional sub-route). */
export function setAppHash(hash: string): void {
  const next = hash.replace(/^#/, "");
  if (window.location.hash.replace(/^#/, "") === next) return;
  window.location.hash = next;
  window.dispatchEvent(new HashChangeEvent("hashchange"));
}