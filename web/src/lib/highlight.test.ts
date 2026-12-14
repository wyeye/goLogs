import { describe, expect, it } from 'vitest';
import { highlightRanges, parseHighlightTerms, tokenizeWithOffsets } from './highlight';

const marked = (text: string, ranges: { start: number; end: number }[]): string[] =>
  ranges.map((range) => text.slice(range.start, range.end));

describe('tokenizeWithOffsets (tokenizer v1 mirror)', () => {
  it('splits words on punctuation and lower-cases them', () => {
    const text = 'Query, timed-out_OK 500';
    const tokens = tokenizeWithOffsets(text);
    expect(tokens.map((token) => token.value)).toEqual(['query', 'timed', 'out_ok', '500']);
    expect(marked(text, tokens)).toEqual(['Query', 'timed', 'out_OK', '500']);
  });

  it('emits overlapping bigrams for CJK runs and single runes alone', () => {
    const text = '查询 超';
    const tokens = tokenizeWithOffsets(text);
    expect(tokens.map((token) => token.value)).toEqual(['查询', '超']);
    expect(marked(text, tokens)).toEqual(['查询', '超']);
  });

  it('splits runs at CJK/non-CJK boundaries', () => {
    const tokens = tokenizeWithOffsets('order查询');
    expect(tokens.map((token) => token.value)).toEqual(['order', '查询']);
  });
});

describe('parseHighlightTerms', () => {
  it('keeps positive words, phrases and contains terms and drops negatives', () => {
    const terms = parseHighlightTerms('timeout -health "query timed out" contains:deadline -contains:pool');
    expect(terms.tokens).toEqual(['timeout']);
    expect(terms.phrases).toEqual([['query', 'timed', 'out']]);
    expect(terms.contains).toEqual(['deadline']);
  });

  it('returns no terms for structurally invalid input', () => {
    expect(parseHighlightTerms('"unbalanced')).toEqual({
      tokens: [],
      phrases: [],
      contains: [],
    });
  });
});

describe('highlightRanges', () => {
  it('highlights token matches case-insensitively on token boundaries', () => {
    const text = 'TIMEOUT while waiting; timeouts are not a token match';
    expect(marked(text, highlightRanges(text, 'timeout'))).toEqual(['TIMEOUT']);
  });

  it('highlights every positive token (AND semantics)', () => {
    const text = 'query timed out after 3s';
    expect(marked(text, highlightRanges(text, 'timed query'))).toEqual(['query', 'timed']);
  });

  it('highlights contiguous phrases only', () => {
    const contiguous = 'query timed out';
    expect(marked(contiguous, highlightRanges(contiguous, '"query timed out"'))).toEqual([
      'query timed out',
    ]);
    const scattered = 'query then timed out';
    expect(highlightRanges(scattered, '"query timed out"')).toEqual([]);
  });

  it('highlights contains: substrings anywhere, including inside words', () => {
    const text = 'context deadline exceeded';
    expect(marked(text, highlightRanges(text, 'contains:deadline'))).toEqual(['deadline']);
    expect(marked(text, highlightRanges(text, 'contains:eadl'))).toEqual(['eadl']);
  });

  it('highlights CJK phrase matches', () => {
    const text = '请求查询超时，稍后重试';
    const ranges = highlightRanges(text, '查询超时');
    expect(marked(text, ranges)).toEqual(['查询超时']);
  });

  it('merges overlapping ranges so no nested marks are produced', () => {
    const text = 'query timed out';
    const ranges = highlightRanges(text, 'query "query timed" contains:query');
    expect(ranges).toEqual([{ start: 0, end: 11 }]);
  });

  it('ignores negative terms and empty queries', () => {
    expect(highlightRanges('timeout', '')).toEqual([]);
    expect(highlightRanges('timeout', '-timeout')).toEqual([]);
  });
});
