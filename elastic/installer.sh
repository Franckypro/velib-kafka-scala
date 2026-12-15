#!/usr/bin/env bash
# Prépare Elasticsearch (types des champs) ou Kibana (tableau de bord). Peut être relancé sans risque.
set -euo pipefail

case "$1" in
  modeles)
    for fichier in /elastic/modeles/*.json; do
      nom=$(basename "$fichier" .json)
      curl -sSf -X PUT "http://elasticsearch:9200/_index_template/$nom" \
        -H "Content-Type: application/json" --data-binary "@$fichier"
      # L'index existe dès le départ : Kibana n'affiche pas d'erreur en attendant les premières données.
      curl -sSf -I "http://elasticsearch:9200/$nom" >/dev/null 2>&1 || curl -sSf -X PUT "http://elasticsearch:9200/$nom"
      echo " $nom"
    done
    ;;
  tableau)
    for _ in $(seq 120); do
      curl -sf http://kibana:5601/api/status | grep -q '"level":"available"' && break
      sleep 3
    done
    curl -sSf -o /dev/null -X POST http://kibana:5601/internal/kibana/settings \
      -H "kbn-xsrf: velib" -H "x-elastic-internal-origin: kibana" -H "Content-Type: application/json" \
      -d '{"changes":{"format:number:defaultLocale":"fr","hideAnnouncements":true,"theme:darkMode":"enabled"}}'
    curl -sSf -X POST "http://kibana:5601/api/saved_objects/_import?overwrite=true" \
      -H "kbn-xsrf: velib" --form file=@/elastic/tableau.ndjson
    echo
    echo "Tableau de bord : http://localhost:5601/app/dashboards#/view/velib"
    ;;
esac
