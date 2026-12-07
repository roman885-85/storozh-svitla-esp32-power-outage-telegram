#!/bin/zsh
# Перевірка розбору графіка YASNO на комп'ютері: tests/yasno/run.sh [відповідь.json …] — без аргументу бере свіжі з YASNO
# (ДнЕМ, ЦЕК, Київ).
cd "${0:A:h}" || exit 1
T=$(mktemp -d) || exit 1
J=("$@")
if [ $# -eq 0 ]; then
  for op in 3/301 3/303 25/902; do
    f="$T/${op/\//-}.json"
    curl -sS -m 30 -A ESP32HTTPClient -o "$f" "https://app.yasno.ua/api/blackout-service/public/shutdowns/regions/${op%/*}/dsos/${op#*/}/planned-outages" || exit 1
    J+=("$f")
  done
fi
clang++ -std=c++17 -O1 -Wall -Wextra -o "$T/yasno-test" test.cpp && "$T/yasno-test" "${J[@]}"
r=$?; rm -rf "$T"; exit $r
