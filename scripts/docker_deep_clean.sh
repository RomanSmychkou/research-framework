#!/usr/bin/env bash
set -euo pipefail

to_win() {
  if command -v cygpath >/dev/null 2>&1; then cygpath -w "$1"
  elif [[ "$1" =~ ^/([a-zA-Z])/(.*)$ ]]; then echo "${BASH_REMATCH[1]^^}:\\${BASH_REMATCH[2]//\//\\}"
  else echo "$1"; fi
}

DOCKER="$(command -v docker || true)"
[[ -z "$DOCKER" && -f "/c/Program Files/Docker/Docker/resources/bin/docker.exe" ]] && \
  DOCKER="/c/Program Files/Docker/Docker/resources/bin/docker.exe"
[[ -n "$DOCKER" ]] || { echo "docker not found"; exit 1; }

ids="$("$DOCKER" ps -aq 2>/dev/null || true)"
[[ -n "$ids" ]] && "$DOCKER" rm -f $ids || true
vols="$("$DOCKER" volume ls -q 2>/dev/null || true)"
[[ -n "$vols" ]] && "$DOCKER" volume rm -f $vols || true
imgs="$("$DOCKER" images -aq 2>/dev/null || true)"
[[ -n "$imgs" ]] && "$DOCKER" rmi -f $imgs || true
"$DOCKER" system prune -af --volumes || true
"$DOCKER" buildx prune -af 2>/dev/null || "$DOCKER" builder prune -af 2>/dev/null || true

mapfile -t VHDX < <(
  powershell.exe -NoProfile -Command \
    'Get-ChildItem "$env:LOCALAPPDATA\Docker" -Recurse -Filter *.vhdx -EA SilentlyContinue | Sort-Object Length -Descending | % FullName' \
    2>/dev/null | tr -d '\r' | sed '/^$/d'
)
((${#VHDX[@]} > 0)) || { echo "no vhdx"; exit 1; }

wsl --shutdown || true
sleep 3

for f in "${VHDX[@]}"; do
  win="$(to_win "$f")"
  [[ "$f" =~ ^[A-Za-z]: ]] && win="${f//\//\\}"
  script="${TEMP:-/tmp}/docker_compact_$$.txt"
  printf 'select vdisk file="%s"\nattach vdisk readonly\ncompact vdisk\ndetach vdisk\nexit\n' "$win" > "$script"
  powershell.exe -NoProfile -Command \
    "Start-Process diskpart.exe -ArgumentList '/s','$(to_win "$script")' -Verb RunAs -Wait"
  rm -f "$script"
done
