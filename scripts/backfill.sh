#!/usr/bin/env bash
# Последовательный backfill диапазона дат.
#
# Падение одной даты не останавливает остальные: это главное свойство. Диапазон
# в месяц упирается то в таймаут источника, то в сетевой сбой, и терять из-за
# одной даты весь прогон нельзя. Список неудачных печатается в конце, код
# выхода ненулевой — чтобы Airflow и CI увидели провал, а не «ну почти».
#
# `set -e` здесь намеренно НЕ включён: он бы прервал цикл на первой же дате.
set -uo pipefail

# Команда вынесена в переменную, чтобы тесты подставили заглушку вместо CLI.
LABOR_MARKET_CMD=${LABOR_MARKET_CMD:-uv run labor-market}
# Готовая партиция пропускается по умолчанию, поэтому повторный backfill
# дотягивает только то, что не доехало.
TARGETS=${TARGETS:-ingest fx}
FLAGS=${FLAGS:-}
START=${START:-}
END=${END:-}

die() {
  echo "backfill: $*" >&2
  exit 2
}

usage() {
  cat >&2 <<'USAGE'
Использование: START=YYYY-MM-DD END=YYYY-MM-DD scripts/backfill.sh
  TARGETS  какие команды гнать за дату (по умолчанию "ingest fx")
  FLAGS    флаги, которые доедут до каждой команды (например --force)
USAGE
  exit 2
}

[[ -n $START && -n $END ]] || usage

iso='^[0-9]{4}-[0-9]{2}-[0-9]{2}$'
[[ $START =~ $iso ]] || die "START=$START не в формате YYYY-MM-DD"
[[ $END =~ $iso ]] || die "END=$END не в формате YYYY-MM-DD"

start_ts=$(date -u -d "$START" +%s) || die "START=$START не разбирается как дата"
end_ts=$(date -u -d "$END" +%s) || die "END=$END не разбирается как дата"
((start_ts <= end_ts)) || die "START=$START позже END=$END"

total_days=$(((end_ts - start_ts) / 86400 + 1))

# Ctrl-C должен убивать весь backfill, а не только текущую дату: без этого
# прерванный прогон молча поехал бы дальше по диапазону.
interrupted=0
trap 'interrupted=1' INT TERM

failures=()
ok=0
skipped=0
index=0
current=$START

log=$(mktemp) || die "не удалось создать временный файл"
trap 'rm -f "$log"' EXIT

while :; do
  index=$((index + 1))
  for target in $TARGETS; do
    ((interrupted)) && break 2

    # shellcheck disable=SC2086 # FLAGS — намеренно несколько слов
    $LABOR_MARKET_CMD "$target" --date "$current" $FLAGS >"$log" 2>&1
    status=$?

    if ((status == 130)); then
      interrupted=1
      break 2
    fi
    if ((status != 0)); then
      failures+=("$current $target")
      printf '[%3d/%3d] %s %-7s ОШИБКА (код %d)\n' \
        "$index" "$total_days" "$current" "$target" "$status"
      sed -e 's/^/          | /' <(tail -n 5 "$log") >&2
      continue
    fi

    if grep -q '"skipped": true' "$log"; then
      # Причин пропуска две: партиция уже опубликована и дата ещё не наступила
      # у источника. Обе — не сбой, но различать их в логе прогона надо.
      skipped=$((skipped + 1))
      reason=$(sed -n 's/.*"reason": "\(.*\)".*/\1/p' "$log" | head -1)
      printf '[%3d/%3d] %s %-7s пропущено%s\n' \
        "$index" "$total_days" "$current" "$target" "${reason:+ ($reason)}"
    else
      ok=$((ok + 1))
      rows=$(grep -oE '"(records_written|currencies)": [0-9]+' "$log" | grep -oE '[0-9]+$' | head -1)
      printf '[%3d/%3d] %s %-7s готово%s\n' \
        "$index" "$total_days" "$current" "$target" "${rows:+ rows=$rows}"
    fi
  done

  [[ $current == "$END" ]] && break
  current=$(date -u -d "$current +1 day" +%F) || die "не удалось сдвинуть дату с $current"
done

echo
if ((interrupted)); then
  echo "backfill прерван на $current" >&2
fi
printf 'backfill %s..%s: готово %d, пропущено %d, неудачно %d\n' \
  "$START" "$END" "$ok" "$skipped" "${#failures[@]}"

if ((${#failures[@]})); then
  echo "неудачные:" >&2
  printf '  %s\n' "${failures[@]}" >&2
fi

((interrupted)) && exit 130
((${#failures[@]} == 0)) || exit 1
exit 0
