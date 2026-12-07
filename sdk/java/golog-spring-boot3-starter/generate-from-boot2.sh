#!/usr/bin/env bash
#
# Generates the Spring Boot 3 starter from the Spring Boot 2 starter
# (single source of truth: golog-spring-boot2-starter). Behaviour is identical;
# only the framework baseline differs.
#
# Rewrites applied to every copied source/resource file:
#   cn.wyeye.golog.spring.boot2      -> cn.wyeye.golog.spring.boot3
#   cn.wyeye.golog.servlet.javax     -> cn.wyeye.golog.servlet.jakarta
#   javax.servlet                    -> jakarta.servlet
#   TaskExecutorCustomizer           -> ThreadPoolTaskExecutorCustomizer
#   getRawStatusCode()               -> getStatusCode().value()
#
# META-INF/spring.factories is dropped: Boot 3 only reads
# META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports.
#
# Usage (from anywhere):
#   sdk/java/golog-spring-boot3-starter/generate-from-boot2.sh
#
# Regenerate and review `git diff` after every change of the Boot 2 starter.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
src="$here/../golog-spring-boot2-starter/src"
dst="$here/src"

if [ ! -d "$src" ]; then
  echo "source tree not found: $src" >&2
  exit 1
fi

rm -rf "$dst/main/java" "$dst/main/resources" "$dst/test/java" "$dst/test/resources"
mkdir -p "$dst/main/java" "$dst/main/resources" "$dst/test/java"

count=0
while IFS= read -r file; do
  rel="${file#$src/}"
  rel="${rel//\/spring\/boot2\//\/spring\/boot3\/}"
  rel="${rel//\/servlet\/javax\//\/servlet\/jakarta\/}"
  mkdir -p "$dst/$(dirname "$rel")"
  sed -e 's/cn\.wyeye\.golog\.spring\.boot2/cn.wyeye.golog.spring.boot3/g' \
      -e 's/cn\.wyeye\.golog\.servlet\.javax/cn.wyeye.golog.servlet.jakarta/g' \
      -e 's/javax\.servlet/jakarta.servlet/g' \
      -e 's/TaskExecutorCustomizer/ThreadPoolTaskExecutorCustomizer/g' \
      -e 's/getRawStatusCode()/getStatusCode().value()/g' \
      "$file" > "$dst/$rel"
  count=$((count + 1))
done < <(find "$src" -type f \( -name '*.java' -o -name '*.json' -o -name '*.imports' \
      -o -name '*.factories' -o -name '*.xml' \) | sort)

# Boot 3 no longer reads EnableAutoConfiguration from spring.factories.
rm -f "$dst/main/resources/META-INF/spring.factories"

echo "generated $count files in $dst"
