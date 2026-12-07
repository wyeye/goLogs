#!/usr/bin/env bash
# Enforces DDD dependency rules (see docs/domain-model.md §6):
#   domain packages import only the stdlib, pkg/kernel, pkg/textindex, pkg/fastjson (pure stdlib JSON
#   helpers), their own context's domain,
#   and (for ingestion/query only) other contexts' domain packages.
set -euo pipefail
cd "$(dirname "$0")/../server"
mod=github.com/wyeye/goLogs/server
fail=0
for dir in internal/*/domain; do
  [ -d "$dir" ] || continue
  ctx=$(echo "$dir" | cut -d/ -f2)
  if ! pkgs=$(go list ./"$dir"/...); then
    echo "depcheck ERROR: go list ./$dir/... failed"; fail=1; continue
  fi
  for p in $pkgs; do
    if ! imports=$(go list -f '{{join .Imports "\n"}}' "$p"); then
      echo "depcheck ERROR: go list imports for $p failed"; fail=1; continue
    fi
    for imp in $imports; do
      case "$imp" in
        "$mod"/pkg/kernel*|"$mod"/pkg/textindex*|"$mod"/pkg/fastjson*) continue ;;
        "$mod"/internal/"$ctx"/domain*) continue ;;
        "$mod"/internal/*/domain*)
          if [ "$ctx" = ingestion ] || [ "$ctx" = query ]; then continue; fi
          echo "VIOLATION: $p imports other context domain $imp"; fail=1 ;;
        "$mod"/*) echo "VIOLATION: domain $p imports $imp"; fail=1 ;;
        */*.*/*|*.*/*) echo "VIOLATION: domain $p imports third-party $imp"; fail=1 ;;
      esac
    done
  done
done
if [ "$fail" -eq 0 ]; then echo "depcheck OK"; fi
exit "$fail"
