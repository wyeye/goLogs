import type { Level } from '../api/types';

/** Coloured level chip (DEBUG/INFO/WARN/ERROR/FATAL). */
export function LevelChip({ level }: { level: Level }): JSX.Element {
  return (
    <span className={`level-chip level-${level.toLowerCase()}`} title={level}>
      {level}
    </span>
  );
}
