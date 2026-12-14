#!/usr/bin/env bash
set +x
set -euo pipefail
cd -- "$(dirname -- "$0")"
umask 077
if ! sha256sum -c .v04-build-ok; then
    echo 'Из v06 выполните MEXC_BUILD_LIVE=1 bash build-and-check.sh и повторите запуск.' >&2
    exit 1
fi
read -rp 'Бюджет одной покупки в USDT [10] > ' budget
read -rp 'Число циклов [1] > ' cycles
read -rp 'Максимум попыток [10] > ' attempts
budget=${budget:-10}
cycles=${cycles:-1}
attempts=${attempts:-10}
if [[ ! $budget =~ ^[0-9]+([.][0-9]+)?$ ]]; then
    echo 'Укажите сумму в USDT цифрами. Для дробной части используйте точку.' >&2
    exit 1
fi
count='^([1-9][0-9]?|100)$'
if [[ ! $cycles =~ $count || ! $attempts =~ $count ]] || (( cycles > attempts )); then
    echo 'Укажите от 1 до 100 попыток и от 1 до числа попыток циклов.' >&2
    exit 1
fi
printf 'Реальные деньги. До %s USDT на покупку, циклов до %s, попыток до %s. Возможен убыток.\n' "$budget" "$cycles" "$attempts"
IFS= read -rp 'Для торговли введите LIVE, для отмены нажмите Enter > ' confirm
if [[ $confirm != LIVE ]]; then
    echo 'Запуск отменён.'
    exit 1
fi
MEXC_LIVE_ACK=I_ACCEPT_REAL_LOSS exec ./target/release/mexc-spread live config.json "$budget" --cycles "$cycles" --attempts "$attempts"
