"""Recalcule en Python les tendances par quartier, puis les compare à ce qu'Elasticsearch a reçu.

Le résultat a traversé Kafka, Kafka Streams, Spark, Kafka de nouveau et Logstash. Une seule valeur différente,
un document en trop ou un document manquant fait échouer le contrôle.
"""

import glob
import json
import sys
import time
import urllib.request
from collections import Counter, defaultdict
from datetime import datetime, timezone
from decimal import ROUND_HALF_UP, Decimal

from controle import DOSSIER, attendu, stations

ELASTIC = "http://localhost:9200"
DEMI_HEURE, PAS = 1800, 300


def quartier(code):
    n = int(code) // 1000
    if n > 20:
        return f"Banlieue, secteur {n}"
    return "Paris 1er" if n == 1 else f"Paris {n}e"


def heure(secondes):
    return datetime.fromtimestamp(secondes, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def tendances_attendues():
    fiches = {s["station_id"]: s for s in stations(DOSSIER / "station_information.json.gz")}
    capacite = Counter()
    for f in fiches.values():
        capacite[quartier(f["stationCode"])] += f["capacity"]

    fenetres = defaultdict(lambda: {"departs": 0, "arrivees": 0, "actives": set()})
    vus = {}
    for fichier in sorted(glob.glob(str(DOSSIER / "station_status_*.json.gz"))):
        lu_a = int(fichier.rsplit("_", 1)[1].split(".")[0])
        for s in stations(fichier):
            cle, avant = s["station_id"], vus.get(s["station_id"])
            if avant == s:
                continue
            vus[cle] = s
            ecart = s["num_bikes_available"] - avant["num_bikes_available"] if avant else 0
            zone, premiere = quartier(fiches[cle]["stationCode"]), lu_a // PAS * PAS
            for debut in range(premiere - DEMI_HEURE + PAS, premiere + PAS, PAS):
                f = fenetres[zone, debut]
                f["arrivees" if ecart > 0 else "departs"] += abs(ecart)
                if ecart:
                    f["actives"].add(cle)

    resultat = {}
    for (zone, debut), f in fenetres.items():
        solde = f["arrivees"] - f["departs"]
        rythme = float((Decimal(solde * 200) / capacite[zone]).quantize(Decimal("0.1"), ROUND_HALF_UP))
        resultat[f"{zone} {heure(debut + DEMI_HEURE)}"] = {
            "zone": zone, "debut": heure(debut), "fin": heure(debut + DEMI_HEURE), "departs": f["departs"],
            "arrivees": f["arrivees"], "solde": solde, "stationsActives": len(f["actives"]),
            "capacite": capacite[zone], "rythme": rythme,
            "tendance": "se vide" if rythme <= -3 else "se remplit" if rythme >= 3 else "stable",
        }
    return resultat


def elastic(chemin, corps=None):
    requete = urllib.request.Request(
        f"{ELASTIC}/{chemin}", json.dumps(corps).encode() if corps else None, {"Content-Type": "application/json"}
    )
    with urllib.request.urlopen(requete, timeout=20) as r:
        return json.load(r)


def documents(index):
    r = elastic(f"{index}/_search", {"size": 10000, "track_total_hits": True})
    assert r["hits"]["total"]["value"] <= 10000, "trop de documents pour une seule lecture"
    return {d["_id"]: {k: v for k, v in d["_source"].items() if k != "@timestamp"} for d in r["hits"]["hits"]}


def obtenu():
    etats = Counter()
    velos = 0
    for s in documents("velib-stations").values():
        etats[s["etat"]] += 1
        velos += s["velos"] if s["etat"] != "muette" else 0
    return documents("velib-tendances"), {
        "stations": sum(etats.values()), "muettes": etats["muette"], "vide": etats["vide"], "pleine": etats["pleine"],
        "velos": velos, "transitions": len(documents("velib-alertes")),
    }


def main():
    tendances, resume = tendances_attendues(), attendu()
    but = {k: resume[k] for k in ("stations", "muettes", "vide", "pleine", "velos", "transitions")}
    lues, trouve, limite = {}, {}, time.time() + 300
    while time.time() < limite:
        try:
            lues, trouve = obtenu()
            if lues == tendances and trouve == but:
                break
        except OSError:
            pass
        time.sleep(3)

    differentes = [k for k in tendances.keys() | lues.keys() if tendances.get(k) != lues.get(k)]
    sens = Counter(t["tendance"] for t in lues.values())
    print(f"{'':34}{'attendu':>10}{'Elastic':>10}")
    for cle, valeur in but.items():
        print(f"{cle:34}{valeur:>10}{trouve.get(cle, 'absent'):>10}{'' if trouve.get(cle) == valeur else '   <- écart'}")
    print(f"{'tendances (quartier, demi-heure)':34}{len(tendances):>10}{len(lues):>10}")
    print(f"Tendances différentes : {len(differentes)} ; {dict(sens)}")
    for k in sorted(differentes)[:3]:
        print(" ", k, "\n    attendu", tendances.get(k), "\n    obtenu ", lues.get(k))
    sys.exit(0 if not differentes and trouve == but else "Les résultats ne correspondent pas.")


if __name__ == "__main__":
    main()
