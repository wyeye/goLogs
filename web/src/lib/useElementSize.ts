import { useLayoutEffect, useState, type RefObject } from 'react';

export interface ElementSize {
  width: number;
  height: number;
}

/**
 * Track the laid-out pixel size of an element.
 *
 * Needed because the SVG chart used to rely on `preserveAspectRatio` scaling a
 * fixed viewBox, which centred the plot inside its card (the chart only filled
 * the middle of the card at wide viewports). Measuring the container lets the
 * SVG use a 1:1 viewBox, so the plot always spans the full card width.
 *
 * jsdom has no `ResizeObserver`, so the hook falls back to a static default
 * (and a `resize` listener when available) instead of throwing in tests.
 */
export function useElementSize(
  ref: RefObject<HTMLElement>,
  fallback: ElementSize,
): ElementSize {
  const [size, setSize] = useState<ElementSize>(fallback);

  useLayoutEffect(() => {
    const node = ref.current;
    if (!node) return;

    const measure = (): void => {
      const rect = node.getBoundingClientRect();
      const width = Math.round(rect.width);
      const height = Math.round(rect.height);
      if (width <= 0 || height <= 0) return;
      setSize((current) =>
        current.width === width && current.height === height ? current : { width, height },
      );
    };

    measure();

    if (typeof ResizeObserver === 'undefined') {
      if (typeof window === 'undefined') return;
      window.addEventListener('resize', measure);
      return () => window.removeEventListener('resize', measure);
    }

    const observer = new ResizeObserver(measure);
    observer.observe(node);
    return () => observer.disconnect();
  }, [ref]);

  return size;
}
