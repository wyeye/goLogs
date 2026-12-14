// Client-side counterpart of the server keyword grammar and tokenizer
// (server/pkg/textindex, docs/api.md §3.2, docs/glseg.md §6).
//
// The server decides which records match; this module only decides *where* the
// positive terms occur inside a displayed field, so the UI can highlight them.
// It intentionally mirrors tokenizer v1: ASCII/non-CJK words are lower-cased
// maximal runs of letters/digits/underscore, CJK runs produce overlapping
// bigrams, and everything else separates tokens.

export interface HighlightRange {
  start: number;
  end: number;
}

export interface HighlightTerms {
  /** Positive word tokens (already lower-cased by the tokenizer). */
  tokens: string[];
  /** Positive phrases, each a list of tokenizer tokens in order. */
  phrases: string[][];
  /** Positive `contains:` substrings, lower-cased. */
  contains: string[];
}

export interface TextToken extends HighlightRange {
  value: string;
}

const CJK_RE = /[\p{Script=Han}\p{Script=Hiragana}\p{Script=Katakana}\p{Script=Hangul}]/u;
const WORD_RE = /[\p{L}\p{Nd}_]/u;
const MAX_TOKEN_RUNES = 64;

const CLASS_NONE = 0;
const CLASS_WORD = 1;
const CLASS_CJK = 2;
type CharClass = typeof CLASS_NONE | typeof CLASS_WORD | typeof CLASS_CJK;

interface PositionedChar {
  lower: string;
  cls: CharClass;
  start: number;
  end: number;
}

function isQuerySpace(ch: string): boolean {
  return ch === ' ' || ch === '\t' || ch === '\n' || ch === '\r' || ch === '\v' || ch === '\f';
}

function classify(ch: string): { lower: string; cls: CharClass } {
  if (ch.length === 1) {
    const code = ch.charCodeAt(0);
    if (code >= 0x61 && code <= 0x7a) return { lower: ch, cls: CLASS_WORD };
    if (code >= 0x41 && code <= 0x5a) {
      return { lower: ch.toLowerCase(), cls: CLASS_WORD };
    }
    if ((code >= 0x30 && code <= 0x39) || code === 0x5f) {
      return { lower: ch, cls: CLASS_WORD };
    }
    if (code < 0x80) return { lower: ch, cls: CLASS_NONE };
  }
  const lower = ch.toLowerCase();
  if (CJK_RE.test(lower)) return { lower, cls: CLASS_CJK };
  if (WORD_RE.test(lower)) return { lower, cls: CLASS_WORD };
  return { lower, cls: CLASS_NONE };
}

/** Tokenize `text` with offsets into the original string (tokenizer v1). */
export function tokenizeWithOffsets(text: string): TextToken[] {
  const chars: PositionedChar[] = [];
  let pos = 0;
  for (const ch of text) {
    const { lower, cls } = classify(ch);
    chars.push({ lower, cls, start: pos, end: pos + ch.length });
    pos += ch.length;
  }

  const tokens: TextToken[] = [];
  let i = 0;
  while (i < chars.length) {
    const cls = chars[i].cls;
    if (cls === CLASS_CJK) {
      let j = i;
      while (j < chars.length && chars[j].cls === CLASS_CJK) j++;
      if (j - i === 1) {
        tokens.push({ value: chars[i].lower, start: chars[i].start, end: chars[i].end });
      } else {
        // Overlapping bigrams, e.g. 查询超时 -> 查询, 询超, 超时.
        for (let k = i; k + 1 < j; k++) {
          tokens.push({
            value: chars[k].lower + chars[k + 1].lower,
            start: chars[k].start,
            end: chars[k + 1].end,
          });
        }
      }
      i = j;
      continue;
    }
    if (cls === CLASS_WORD) {
      let j = i;
      while (j < chars.length && chars[j].cls === CLASS_WORD) j++;
      // The tokenizer truncates long runs to 64 runes but keeps scanning them.
      const capEnd = Math.min(j, i + MAX_TOKEN_RUNES);
      tokens.push({
        value: chars.slice(i, capEnd).map((c) => c.lower).join(''),
        start: chars[i].start,
        end: chars[capEnd - 1].end,
      });
      i = j;
      continue;
    }
    i++;
  }
  return tokens;
}

/** Read one quoted or bare term starting at `i` (mirrors scanKeywordValue). */
function scanTerm(
  query: string,
  i: number,
): { value: string; quoted: boolean; next: number } | null {
  if (query[i] === '"') {
    const end = query.indexOf('"', i + 1);
    if (end < 0) return null;
    const next = end + 1;
    if (next < query.length && !isQuerySpace(query[next])) return null;
    return { value: query.slice(i + 1, end), quoted: true, next };
  }
  let j = i;
  while (j < query.length && !isQuerySpace(query[j])) {
    if (query[j] === '"') return null;
    j++;
  }
  return { value: query.slice(i, j), quoted: false, next: j };
}

/**
 * Parse the positive terms of a `q` expression for highlighting. Negated terms
 * (`-foo`, `-contains:foo`) are deliberately dropped: they exclude records and
 * are never highlighted. Structurally invalid input yields no terms.
 */
export function parseHighlightTerms(query: string): HighlightTerms {
  const out: HighlightTerms = { tokens: [], phrases: [], contains: [] };
  const tokenSet = new Set<string>();
  const containsSet = new Set<string>();
  let i = 0;
  while (i < query.length) {
    while (i < query.length && isQuerySpace(query[i])) i++;
    if (i >= query.length) break;
    let negative = false;
    if (query[i] === '-' && i + 1 < query.length && !isQuerySpace(query[i + 1])) {
      negative = true;
      i++;
    }
    let isContains = false;
    if (query.slice(i, i + 9).toLowerCase() === 'contains:') {
      isContains = true;
      i += 9;
    }
    if (i >= query.length) break;
    const term = scanTerm(query, i);
    if (!term) return { tokens: [], phrases: [], contains: [] };
    i = term.next;
    if (negative) continue; // only positive terms are highlighted
    if (isContains) {
      const text = term.value.toLowerCase();
      if (text && !containsSet.has(text)) {
        containsSet.add(text);
        out.contains.push(text);
      }
      continue;
    }
    const tokens = tokenizeWithOffsets(term.value);
    if (tokens.length === 0) continue;
    if (term.quoted) {
      out.phrases.push(tokens.map((t) => t.value));
    } else {
      for (const token of tokens) {
        if (tokenSet.has(token.value)) continue;
        tokenSet.add(token.value);
        out.tokens.push(token.value);
      }
    }
  }
  return out;
}

/** All case-insensitive occurrences of `needle` in `text` (clamped). */
function findAllFold(text: string, needle: string): HighlightRange[] {
  if (!needle) return [];
  const haystack = text.toLowerCase();
  const ranges: HighlightRange[] = [];
  let from = 0;
  for (;;) {
    const index = haystack.indexOf(needle, from);
    if (index < 0) break;
    ranges.push({ start: index, end: Math.min(index + needle.length, text.length) });
    from = index + Math.max(needle.length, 1);
  }
  return ranges;
}

function mergeRanges(ranges: HighlightRange[]): HighlightRange[] {
  if (ranges.length <= 1) return ranges;
  const sorted = [...ranges].sort((a, b) => a.start - b.start);
  const merged: HighlightRange[] = [sorted[0]];
  for (let i = 1; i < sorted.length; i++) {
    const current = sorted[i];
    const last = merged[merged.length - 1];
    if (current.start <= last.end) {
      if (current.end > last.end) last.end = current.end;
      continue;
    }
    merged.push({ ...current });
  }
  return merged;
}

/** Merged, non-overlapping ranges of `text` to wrap in `<mark>`. */
export function highlightRanges(text: string, query: string | null | undefined): HighlightRange[] {
  if (!text || !query) return [];
  const terms = parseHighlightTerms(query);
  if (terms.tokens.length === 0 && terms.phrases.length === 0 && terms.contains.length === 0) {
    return [];
  }
  const ranges: HighlightRange[] = [];
  const tokens = tokenizeWithOffsets(text);

  if (terms.tokens.length > 0) {
    const positives = new Set(terms.tokens);
    for (const token of tokens) {
      if (positives.has(token.value)) ranges.push({ start: token.start, end: token.end });
    }
  }

  for (const phrase of terms.phrases) {
    if (phrase.length === 0) continue;
    for (let i = 0; i + phrase.length <= tokens.length; i++) {
      let matched = true;
      for (let k = 0; k < phrase.length; k++) {
        if (tokens[i + k].value !== phrase[k]) {
          matched = false;
          break;
        }
      }
      if (matched) {
        const start = tokens[i].start;
        const end = tokens[i + phrase.length - 1].end;
        ranges.push({ start, end });
      }
    }
  }

  for (const needle of terms.contains) {
    ranges.push(...findAllFold(text, needle));
  }

  return mergeRanges(ranges);
}
