import { useEffect, useState } from 'react';

/**
 * A touch screen has no hover, so a mark whose note opens on hover opens it on a tap instead, and a
 * tap anywhere but another such mark closes it. Returns the open mark's id and a toggle for each
 * mark's `onClick`; with a mouse the toggle does nothing and hover keeps working as before.
 */
export function useTapNote(markSelector: string) {
  const [open, setOpen] = useState<string | null>(null);
  useEffect(() => {
    if (open === null) return;
    const close = (e: PointerEvent) => {
      if (!(e.target as Element).closest?.(markSelector)) setOpen(null);
    };
    document.addEventListener('pointerdown', close);
    return () => document.removeEventListener('pointerdown', close);
  }, [open, markSelector]);
  const toggle = (id: string) => {
    if (!matchMedia('(hover: none)').matches) return;
    setOpen((current) => (current === id ? null : id));
  };
  return [open, toggle] as const;
}
