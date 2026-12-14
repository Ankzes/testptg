#!/usr/bin/env bash
set +x
set -euo pipefail
cd -- "$(dirname -- "$0")"
umask 077
if ! sha256sum -c .v04-build-ok; then
    echo 'Из v06 выполните MEXC_BUILD_LIVE=1 bash build-and-check.sh и повторите запуск.' >&2
    exit 1
fi
if (( $# != 0 && $# != 1 && $# != 3 )); then
    echo 'Запуск из v06 — bash live.sh [сумма] или bash live.sh сумма циклы попытки' >&2
    exit 1
fi
budget=${1-10}
if [[ ! $budget =~ ^[0-9]+([.][0-9]+)?$ ]]; then
    echo 'Укажите сумму в USDT цифрами. Для дробной части используйте точку.' >&2
    exit 1
fi
if (( $# == 3 )); then
    count='^([1-9][0-9]?|100)$'
    if [[ ! $2 =~ $count || ! $3 =~ $count ]] || (( $2 > $3 )); then
        echo 'Укажите от 1 до 100 попыток и от 1 до числа попыток циклов.' >&2
        exit 1
    fi
    printf 'Реальные деньги. До %s USDT на покупку, циклов до %s, попыток до %s. Возможен убыток.\n' "$budget" "$2" "$3"
    set -- --cycles "$2" --attempts "$3"
else
    printf 'Реальные деньги. До %s USDT на покупку, непрерывная торговля. Возможен убыток.\n' "$budget"
    set -- --continuous
fi
MEXC_LIVE_ACK=I_ACCEPT_REAL_LOSS exec ./target/release/mexc-spread live config.json "$budget" "$@"
