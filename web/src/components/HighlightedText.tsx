import { Fragment, useMemo } from 'react';
import { highlightRanges } from '../lib/highlight';

export interface HighlightedTextProps {
  text: string;
  /** Raw `q` expression from the URL; null/empty renders plain text. */
  query?: string | null;
}

/**
 * Renders `text` with the positive terms of the keyword query wrapped in
 * `<mark class="hl">`. Matching semantics live on the server; this only
 * mirrors tokenizer v1 to locate the terms inside the displayed field.
 */
export function HighlightedText({ text, query }: HighlightedTextProps): JSX.Element {
  const ranges = useMemo(() => highlightRanges(text, query), [text, query]);
  if (ranges.length === 0) return <>{text}</>;
  const parts: JSX.Element[] = [];
  let cursor = 0;
  ranges.forEach((range, index) => {
    if (range.start > cursor) parts.push(<Fragment key={`t${index}`}>{text.slice(cursor, range.start)}</Fragment>);
    parts.push(
      <mark key={`m${index}`} className="hl">
        {text.slice(range.start, range.end)}
      </mark>,
    );
    cursor = range.end;
  });
  if (cursor < text.length) parts.push(<Fragment key="tail">{text.slice(cursor)}</Fragment>);
  return <>{parts}</>;
}
