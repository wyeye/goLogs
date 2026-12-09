/** Canonical log levels of the goLogs protocol (docs/protocol.md §2.3). */

export const DEBUG = 10;
export const INFO = 20;
export const WARN = 30;
export const ERROR = 40;
export const FATAL = 50;

export type LevelName = 'DEBUG' | 'INFO' | 'WARN' | 'ERROR' | 'FATAL';
export type LevelInput = number | string;

export const LEVEL_NAMES: readonly LevelName[] = ['DEBUG', 'INFO', 'WARN', 'ERROR', 'FATAL'];

const NAME_NUMBERS: Record<LevelName, number> = {
  DEBUG,
  INFO,
  WARN,
  ERROR,
  FATAL,
};

const NUMBER_NAMES: Record<number, LevelName> = {
  [DEBUG]: 'DEBUG',
  [INFO]: 'INFO',
  [WARN]: 'WARN',
  [ERROR]: 'ERROR',
  [FATAL]: 'FATAL',
};

const ALIASES: Record<string, LevelName> = {
  trace: 'DEBUG',
  debug: 'DEBUG',
  verbose: 'DEBUG',
  info: 'INFO',
  information: 'INFO',
  notice: 'INFO',
  log: 'INFO',
  warn: 'WARN',
  warning: 'WARN',
  error: 'ERROR',
  err: 'ERROR',
  fatal: 'FATAL',
  critical: 'FATAL',
  panic: 'FATAL',
};

function numberToCanonical(n: number): number {
  if (n < INFO) return DEBUG;
  if (n < WARN) return INFO;
  if (n < ERROR) return WARN;
  if (n < FATAL) return ERROR;
  return FATAL;
}

/**
 * Map any level onto the canonical numeric level (10/20/30/40/50).
 *
 * Strings accept the canonical names and the usual aliases (`trace`,
 * `warning`, `critical`, ...). Plain numbers map to the next lower canonical
 * level (`<=10` DEBUG ... `>=50` FATAL). Throws `TypeError` for anything else.
 */
export function canonicalNumeric(value: LevelInput): number {
  if (typeof value === 'string') {
    const text = value.trim();
    if (text === '') throw new TypeError('invalid level (empty)');
    const name = ALIASES[text.toLowerCase()];
    if (name !== undefined) return NAME_NUMBERS[name];
    const n = Number(text);
    if (Number.isFinite(n)) return numberToCanonical(n);
    throw new TypeError(`invalid level ${JSON.stringify(value)} (want DEBUG, INFO, WARN, ERROR, FATAL or a number)`);
  }
  if (typeof value === 'number' && Number.isFinite(value)) return numberToCanonical(value);
  throw new TypeError(`invalid level ${String(value)}`);
}

/** Canonical level name of {@link canonicalNumeric}. */
export function canonicalLevel(value: LevelInput): LevelName {
  return NUMBER_NAMES[canonicalNumeric(value)] as LevelName;
}

/** Map a pino numeric level (10 trace ... 60 fatal) onto the canonical level. */
export function pinoLevelToCanonical(level: number): LevelName {
  if (level <= 20) return 'DEBUG';
  if (level <= 30) return 'INFO';
  if (level <= 40) return 'WARN';
  if (level <= 50) return 'ERROR';
  return 'FATAL';
}
