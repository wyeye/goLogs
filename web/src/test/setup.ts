// Vitest + jsdom setup: jest-dom matchers and the browser APIs jsdom lacks
// (ResizeObserver for @tanstack/react-virtual, matchMedia for the theme,
// IntersectionObserver for infinite scroll, clipboard for copy buttons).

import '@testing-library/jest-dom/vitest';
import { afterEach, vi } from 'vitest';
import { cleanup } from '@testing-library/react';

const isDOM = typeof window !== 'undefined' && typeof document !== 'undefined';

afterEach(() => {
  if (isDOM) cleanup();
  if (typeof localStorage !== 'undefined') localStorage.clear();
});

class ResizeObserverMock implements ResizeObserver {
  private readonly callback: ResizeObserverCallback;

  constructor(callback: ResizeObserverCallback) {
    this.callback = callback;
  }

  observe(target: Element): void {
    const rect = target.getBoundingClientRect();
    this.callback(
      [
        {
          target,
          contentRect: rect,
          borderBoxSize: [{ inlineSize: rect.width, blockSize: rect.height }],
          contentBoxSize: [{ inlineSize: rect.width, blockSize: rect.height }],
          devicePixelContentBoxSize: [{ inlineSize: rect.width, blockSize: rect.height }],
        },
      ],
      this,
    );
  }

  unobserve(): void {}
  disconnect(): void {}
}

if (!isDOM) {
  // Node-environment tests (API contract test) need no DOM polyfills.
} else {
  installDomPolyfills();
}

function installDomPolyfills(): void {
globalThis.ResizeObserver = ResizeObserverMock;

if (!window.matchMedia) {
  window.matchMedia = ((query: string) => ({
    matches: false,
    media: query,
    onchange: null,
    addListener: () => undefined,
    removeListener: () => undefined,
    addEventListener: () => undefined,
    removeEventListener: () => undefined,
    dispatchEvent: () => false,
  })) as unknown as typeof window.matchMedia;
}

class IntersectionObserverMock implements IntersectionObserver {
  readonly root: Element | Document | null = null;
  readonly rootMargin = '';
  readonly thresholds: readonly number[] = [];
  private readonly callback: IntersectionObserverCallback;

  constructor(callback: IntersectionObserverCallback) {
    this.callback = callback;
  }

  observe(target: Element): void {
    this.callback(
      [{ isIntersecting: false, target, intersectionRatio: 0 } as IntersectionObserverEntry],
      this,
    );
  }
  unobserve(): void {}
  disconnect(): void {}
  takeRecords(): IntersectionObserverEntry[] {
    return [];
  }
}

globalThis.IntersectionObserver = IntersectionObserverMock as unknown as typeof IntersectionObserver;

Element.prototype.scrollIntoView = vi.fn();

if (!navigator.clipboard) {
  Object.defineProperty(navigator, 'clipboard', {
    configurable: true,
    value: { writeText: vi.fn().mockResolvedValue(undefined) },
  });
}

// jsdom has no layout: give elements a non-zero default size so virtualizers
// can render something. Tests that need precise sizes pass explicit rects.
Object.defineProperty(HTMLElement.prototype, 'offsetHeight', {
  configurable: true,
  get(this: HTMLElement) {
    return this.dataset.testHeight ? Number(this.dataset.testHeight) : 600;
  },
});
Object.defineProperty(HTMLElement.prototype, 'offsetWidth', {
  configurable: true,
  get() {
    return 1200;
  },
});

// jsdom has no layout: the virtualizer reads clientWidth/clientHeight of the
// scroll element, which would be 0 and render no rows.
Object.defineProperty(Element.prototype, 'clientHeight', {
  configurable: true,
  get() {
    return 600;
  },
});
Object.defineProperty(Element.prototype, 'clientWidth', {
  configurable: true,
  get() {
    return 1200;
  },
});

// jsdom's getBoundingClientRect always returns zeros, which breaks virtualizers
// that measure elements. Return a stable, non-zero box instead.
Element.prototype.getBoundingClientRect = function getBoundingClientRect(): DOMRect {
  const height =
    this instanceof HTMLElement && this.dataset.testHeight
      ? Number(this.dataset.testHeight)
      : 600;
  return {
    x: 0,
    y: 0,
    top: 0,
    left: 0,
    right: 1200,
    bottom: height,
    width: 1200,
    height,
    toJSON: () => ({}),
  } as DOMRect;
};
}
