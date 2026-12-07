#!/usr/bin/env bash
#
# Generates the jakarta.servlet flavour of the goLogs servlet filter from the
# javax source tree (single source of truth: golog-servlet-javax).
#
# Behaviour is identical by construction; only the servlet API package and the
# Java package name differ:
#
#   javax.servlet...            -> jakarta.servlet...
#   cn.wyeye.golog.servlet.javax -> cn.wyeye.golog.servlet.jakarta
#
# Usage (from anywhere):
#   sdk/java/golog-servlet-jakarta/generate-from-javax.sh
#
# Regenerate and review `git diff` after every change of the javax module.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
src="$here/../golog-servlet-javax/src"
dst="$here/src"

if [ ! -d "$src" ]; then
  echo "source tree not found: $src" >&2
  exit 1
fi

rm -rf "$dst/main/java" "$dst/test/java"
mkdir -p "$dst/main/java" "$dst/test/java"

count=0
while IFS= read -r file; do
  rel="${file#$src/}"
  # Keep the directory layout in sync with the rewritten package declaration.
  rel="${rel//\/servlet\/javax\//\/servlet\/jakarta\/}"
  mkdir -p "$dst/$(dirname "$rel")"
  sed -e 's/cn\.wyeye\.golog\.servlet\.javax/cn.wyeye.golog.servlet.jakarta/g' \
      -e 's/javax\.servlet/jakarta.servlet/g' \
      "$file" > "$dst/$rel"
  count=$((count + 1))
done < <(find "$src" -name '*.java' | sort)

echo "generated $count source files in $dst"
