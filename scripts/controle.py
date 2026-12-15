"""Recalcule en Python, à partir des fichiers enregistrés, ce que Kafka Streams doit trouver, puis compare.

Le calcul est volontairement écrit une deuxième fois, sans rien reprendre du code Scala : si un relevé était
perdu ou compté deux fois dans le flux, les totaux ne tomberaient pas juste.
"""

import glob
import gzip
import json
import re
import sys
import time
import urllib.request
from pathlib import Path

DOSSIER = Path(__file__).resolve().parent.parent / "enregistrements"
API = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:8090"


def stations(fichier):
    with gzip.open(fichier, "rt", encoding="utf-8") as f:
        return json.load(f)["data"]["stations"]


def etat(s):
    if not (s["is_installed"] == 1 and s["is_renting"] == 1 and s["is_returning"] == 1):
        return "hors service"
    if s["num_bikes_available"] == 0:
        return "vide"
    return "pleine" if s["num_docks_available"] == 0 else "normale"


def attendu():
    connues = {s["station_id"] for s in stations(DOSSIER / "station_information.json.gz")}
    derniers, vus = {}, {}
    t = {"relevesTraites": 0, "departs": 0, "arrivees": 0, "transitions": 0}
    for fichier in sorted(glob.glob(str(DOSSIER / "station_status_*.json.gz"))):
        lu_a = int(re.search(r"(\d+)\.json", fichier).group(1))
        for s in stations(fichier):
            cle = s["station_id"]
            if vus.get(cle) == s:
                continue
            vus[cle] = s
            detail = sum(n for d in s["num_bikes_available_types"] for n in d.values())
            assert cle in connues and detail == s["num_bikes_available"] and s["last_reported"] <= lu_a + 300, s
            avant = derniers.get(cle)
            derniers[cle] = {**s, "lu_a": lu_a}
            t["relevesTraites"] += 1
            if avant:
                ecart = s["num_bikes_available"] - avant["num_bikes_available"]
                t["arrivees" if ecart > 0 else "departs"] += abs(ecart)
                t["transitions"] += etat(s) != etat(avant)
    vivantes = [s for s in derniers.values() if s["lu_a"] - s["last_reported"] <= 24 * 3600]
    t["stations"], t["muettes"], t["rejets"] = len(derniers), len(derniers) - len(vivantes), 0
    t["velos"] = sum(s["num_bikes_available"] for s in vivantes)
    for e in ("normale", "vide", "pleine", "hors service"):
        t[e] = sum(etat(s) == e for s in vivantes)
    # Des relevés où rien ne bouge ne prouveraient rien : le contrôle doit porter sur de vrais mouvements.
    assert min(t["departs"], t["arrivees"], t["transitions"]) > 0, "enregistrements sans mouvement"
    return t


def obtenu():
    with urllib.request.urlopen(f"{API}/api/resume", timeout=10) as r:
        d = json.load(r)
    return {
        "relevesTraites": d["relevesTraites"], "departs": d["mouvements"]["departs"],
        "arrivees": d["mouvements"]["arrivees"], "transitions": d["transitions"], "stations": d["stations"],
        "muettes": d["muettes"], "rejets": sum(d["rejets"].values()),
        "velos": d["velosMecaniques"] + d["velosElectriques"], **d["parEtat"],
    }


def main():
    but, trouve, limite = attendu(), {}, time.time() + 240
    while time.time() < limite:
        try:
            trouve = obtenu()
            if trouve == but:
                break
        except OSError:
            pass
        time.sleep(2)
    print(f"{'':16}{'attendu':>10}{'Kafka':>10}")
    for cle, valeur in but.items():
        signe = "" if trouve.get(cle) == valeur else "   <- écart"
        print(f"{cle:16}{valeur:>10}{trouve.get(cle, 'absent'):>10}{signe}")
    sys.exit(0 if trouve == but else "Les résultats ne correspondent pas.")


if __name__ == "__main__":
    main()
