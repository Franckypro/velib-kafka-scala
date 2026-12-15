#!/usr/bin/env bash
# Rejoue les relevés enregistrés dans un vrai Kafka et compare le résultat à un calcul indépendant.
#  1. Le traitement est tué net dès ses premiers résultats, puis relancé : rien ne doit manquer.
#  2. Le collecteur renvoie tous les relevés : rien ne doit être compté deux fois.
set -euo pipefail
cd "$(dirname "$0")/.."
PYTHON=$(command -v python3 || true)
"$PYTHON" -c "" 2>/dev/null || PYTHON=python
COMPOSE=(docker compose -f compose.yaml -f compose.rejeu.yaml)
# GARDER=1 laisse tout tourner à la fin, pour consulter le tableau de bord sur http://localhost:8090.
trap '[ -n "${GARDER:-}" ] || "${COMPOSE[@]}" down --volumes >/dev/null 2>&1' EXIT

"${COMPOSE[@]}" down --volumes >/dev/null 2>&1 || true
"${COMPOSE[@]}" up --detach --build

echo "== 1. Traitement tué net en plein travail, puis relancé"
for _ in $(seq 2400); do
  deja=$(curl -sf http://localhost:8090/api/resume | sed -E 's/.*"relevesTraites":([0-9]+).*/\1/' || true)
  [ "${deja:-0}" -gt 0 ] && break
  sleep 0.05
done
[ "${deja:-0}" -gt 0 ] || { echo "Aucun résultat après deux minutes" >&2; "${COMPOSE[@]}" logs --tail 40 >&2; exit 1; }
"${COMPOSE[@]}" kill --signal SIGKILL flux
echo "Tué après $deja relevés traités"
"${COMPOSE[@]}" up --detach --no-build flux
"$PYTHON" scripts/controle.py

echo "== 2. Tous les relevés renvoyés une deuxième fois"
"${COMPOSE[@]}" run --rm collecteur
"${COMPOSE[@]}" exec -T kafka bash -c '
  for i in $(seq 60); do
    r=$(/opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group velib-flux 2>/dev/null |
        awk "/velib.stations.releves/ { n++; s += \$6 } END { print n + 0, s + 0 }")
    [ "$r" = "3 0" ] && echo "Tous les messages sont lus" && exit 0
    sleep 2
  done
  echo "Retard restant : $r" >&2; exit 1'
"$PYTHON" scripts/controle.py
echo "== Résultats identiques : rien de perdu, rien compté deux fois"
