#!/usr/bin/env bash
set +x
set -euo pipefail
cd -- "$(dirname -- "$0")"
umask 077
if [[ -e .env || -L .env ]]; then
    echo 'Файл .env уже существует. Для замены ключей откройте его локально на VPS.' >&2
    exit 1
fi
read -rsp 'MEXC API Key: ' mexc_key
printf '\n'
read -rsp 'MEXC Secret Key: ' mexc_secret
printf '\n'
export LC_ALL=C
if [[ ! $mexc_key =~ ^[[:graph:]]{1,512}$ || ! $mexc_secret =~ ^[[:graph:]]{1,512}$ ]]; then
    echo 'Введите оба значения без пробелов.' >&2
    exit 1
fi
tmp=$(mktemp .env.XXXXXXXX)
trap 'unlink -- "$tmp"' EXIT
printf 'MEXC_API_KEY=%s\nMEXC_API_SECRET=%s\n' "$mexc_key" "$mexc_secret" > "$tmp"
ln -T -- "$tmp" .env
echo 'Ключи сохранены в v06/.env с правами 600.'
