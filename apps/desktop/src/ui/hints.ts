/** How long the pointer rests on an element before its hint shows. */
export const HINT_DELAY_MS = 400;

const GAP = 6;
const EDGE = 8;

/**
 * Shows each element's `title` as a hint drawn by the page.
 *
 * The app's web view does not draw the native tooltip, so a `title` alone is
 * never seen there. While a hint shows, the element's `title` is held back so
 * that a browser which does draw the native one shows only ours.
 *
 * Returns a function that removes the listeners and any hint showing.
 */
export function installHints(doc: Document): () => void {
  let timer: ReturnType<typeof setTimeout> | undefined;
  let shown: {
    owner: HTMLElement;
    title: string;
    box: HTMLElement | null;
  } | null = null;

  const hide = () => {
    if (timer !== undefined) clearTimeout(timer);
    timer = undefined;
    if (shown === null) return;
    shown.box?.remove();
    // Only give the title back if nothing set a new one meanwhile.
    if (shown.owner.getAttribute("title") === "") {
      shown.owner.setAttribute("title", shown.title);
    }
    shown = null;
  };

  const place = (box: HTMLElement, owner: HTMLElement) => {
    const at = owner.getBoundingClientRect();
    const size = box.getBoundingClientRect();
    const view = doc.documentElement;
    const left = Math.max(
      EDGE,
      Math.min(at.left, view.clientWidth - size.width - EDGE),
    );
    const below = at.bottom + GAP;
    const top =
      below + size.height + EDGE > view.clientHeight
        ? Math.max(EDGE, at.top - GAP - size.height)
        : below;
    box.style.left = `${String(left)}px`;
    box.style.top = `${String(top)}px`;
  };

  const onOver = (event: Event) => {
    const target = event.target;
    if (!(target instanceof Element)) return;
    const owner = target.closest<HTMLElement>("[title]");
    if (owner === shown?.owner) return;
    hide();
    const title = owner?.getAttribute("title") ?? "";
    if (owner === null || title === "") return;
    shown = { owner, title, box: null };
    owner.setAttribute("title", "");
    timer = setTimeout(() => {
      if (shown === null) return;
      const box = doc.createElement("div");
      box.setAttribute("role", "tooltip");
      box.className = "hint";
      box.textContent = title;
      doc.body.append(box);
      shown.box = box;
      place(box, owner);
    }, HINT_DELAY_MS);
  };

  const onOut = (event: Event) => {
    if (shown === null) return;
    const to = (event as PointerEvent).relatedTarget;
    if (to instanceof Node && shown.owner.contains(to)) return;
    hide();
  };

  doc.addEventListener("pointerover", onOver);
  doc.addEventListener("pointerout", onOut);
  doc.addEventListener("keydown", hide);
  doc.addEventListener("pointerdown", hide);
  doc.addEventListener("scroll", hide, true);
  return () => {
    hide();
    doc.removeEventListener("pointerover", onOver);
    doc.removeEventListener("pointerout", onOut);
    doc.removeEventListener("keydown", hide);
    doc.removeEventListener("pointerdown", hide);
    doc.removeEventListener("scroll", hide, true);
  };
}
