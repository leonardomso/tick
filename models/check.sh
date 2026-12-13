#!/bin/sh
# Checks the models with everystate. Usage: models/check.sh [-large] [folder...]
#
#   X.cfg        must pass
#   Large*.cfg   must pass too, but runs only with -large
#   Broken*.cfg  has one mistake on purpose, so everystate must find it
set -u
cd "$(dirname "$0")" || exit 1
large=no
if [ "${1:-}" = "-large" ]; then
  large=yes
  shift
fi
[ $# -gt 0 ] || set -- */
failed=0
for dir in "$@"; do
  dir=${dir%/}
  for cfg in "$dir"/*.cfg; do
    name=$(basename "$cfg")
    spec=$(ls "$dir"/*.tla | grep -v /Trace | head -n 1) # a Trace needs a recorded run
    case $name in Large*) [ $large = yes ] || continue ;; esac
    out=$(everystate -workers auto -config "$cfg" "$spec" 2>&1)
    code=$?
    case $name in
      Broken*) [ $code -ge 11 ] && [ $code -le 13 ] && result=ok || result=FAILED ;;
      *) [ $code -eq 0 ] && result=ok || result=FAILED ;;
    esac
    states=$(printf '%s\n' "$out" | grep -o '[0-9,]* distinct states' | tail -n 1)
    printf '%-7s %s/%s (exit %s, %s)\n' "$result" "$dir" "$name" "$code" "${states:-no count}"
    if [ $result = FAILED ]; then
      failed=1
      printf '%s\n' "$out" | tail -n 60
    fi
  done
done
exit $failed
