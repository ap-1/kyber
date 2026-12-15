import { useEffect, useReducer, useRef } from 'react';
import { SharedCanvas, type SharedCanvasOptions } from '../../examples/draw/src/canvas.ts';

export * from '../../examples/draw/src/canvas.ts';

/**
 * The shared canvas of `examples/draw` (https://draw.kybersql.com) on `canvasRef`, re-rendering on every change it
 * reports. Returns undefined until the canvas has mounted.
 */
export function useSharedCanvas({
  canvasRef,
  api,
  dark,
  enabled = true,
}: {
  canvasRef: React.RefObject<HTMLCanvasElement | null>;
  dark: boolean;
  enabled?: boolean;
} & Pick<SharedCanvasOptions, 'api'>) {
  const [, changed] = useReducer((n: number) => n + 1, 0);
  const board = useRef<SharedCanvas | undefined>(undefined);
  useEffect(() => {
    if (!enabled || !canvasRef.current) return;
    board.current = new SharedCanvas(canvasRef.current, { api, dark, onChange: changed });
    changed();
    return () => {
      board.current?.destroy();
      board.current = undefined;
    };
  }, [api, enabled]);
  useEffect(() => board.current?.setDark(dark), [dark]);
  return board.current;
}
