#!/usr/bin/env bash
# Rejoue les relevés enregistrés à travers toute la chaîne, jusqu'à Elasticsearch, et compare chaque tendance à
# un calcul indépendant. Spark et Logstash sont tués net en plein travail, puis relancés.
set -euo pipefail
cd "$(dirname "$0")/.."
PYTHON=$(command -v python3 || true)
"$PYTHON" -c "" 2>/dev/null || PYTHON=python
# Petits lots : Spark met à jour chaque fenêtre plusieurs fois, et on a le temps de le couper au milieu.
export MESSAGES_PAR_LOT=400 PAUSE_SECONDES=1
TOTAL=$("$PYTHON" -c "import sys; sys.path.insert(0, 'scripts'); import controle; print(controle.attendu()['relevesTraites'])")
COMPOSE=(docker compose -f compose.yaml -f compose.analyse.yaml -f compose.rejeu.yaml)
# GARDER=1 laisse tout tourner à la fin, pour ouvrir Kibana sur http://localhost:5601.
trap '[ -n "${GARDER:-}" ] || "${COMPOSE[@]}" down --volumes >/dev/null 2>&1' EXIT

lots() { "${COMPOSE[@]}" exec -T tendances sh -c 'ls /reprise/tendances/commits 2>/dev/null | wc -l' || echo 0; }
ecritures() { curl -sf "http://localhost:9200/velib-stations/_stats/indexing" | sed -E 's/.*"index_total":([0-9]+).*/\1/' || echo 0; }

# couper <service> <mesure> : attend le premier signe d'activité, puis tue le service
couper() {
  local service=$1 mesure=$2 n=0
  for _ in $(seq 1200); do
    n=$($mesure)
    [ "${n:-0}" -ge "$3" ] && break
    sleep 0.1
  done
  [ "${n:-0}" -ge "$3" ] || { "${COMPOSE[@]}" logs --tail 40 "$service" >&2; exit 1; }
  "${COMPOSE[@]}" kill --signal SIGKILL "$service"
  echo "$service tué : $n $4"
}

"${COMPOSE[@]}" down --volumes >/dev/null 2>&1 || true
"${COMPOSE[@]}" up --detach --build

echo "== Spark et Logstash tués net en plein travail, puis relancés"
couper tendances lots 5 "lots traités sur environ $((TOTAL / MESSAGES_PAR_LOT + 1))"
couper logstash ecritures 1 "écritures de stations sur au moins $TOTAL"
"${COMPOSE[@]}" up --detach --no-build tendances logstash

"$PYTHON" scripts/controle_analyse.py
echo "== Toutes les tendances sont identiques au calcul indépendant"
