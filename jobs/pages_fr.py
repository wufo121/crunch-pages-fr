import sys

from pyspark import SparkConf, SparkContext

jour = sys.argv[1] if len(sys.argv) > 1 else "20261101"
chemin = f"file:///work/data/pageviews/{jour}/pageviews-{jour}-*.gz"


def parse(ligne):
    """(titre, vues) si la ligne est valide, sinon liste vide."""
    champs = ligne.split(" ")
    if len(champs) < 3 or champs[0] not in ("fr", "fr.m"):
        return []
    titre = champs[1]
    if titre == "-" or ":" in titre:
        return []
    try:
        return [(titre, int(champs[2]))]
    except ValueError:
        return []


def nb_mots(titre):
    return len([m for m in titre.split("_") if m])


sc = SparkContext(conf=SparkConf().setAppName(f"pages_fr_{jour}").setMaster("spark://spark-master:7077"))

# Vues par article, additionnées sur desktop, mobile et toutes les heures
articles = (
    sc.textFile(chemin)
    .flatMap(parse)
    .reduceByKey(lambda a, b: a + b)
    .cache()
)

q1 = articles.count()
q2 = articles.values().sum()
q3 = articles.takeOrdered(10, key=lambda kv: (-kv[1], kv[0]))
q4 = sorted(
    articles.map(lambda kv: (nb_mots(kv[0]), kv[1]))
    .reduceByKey(lambda a, b: a + b)
    .collect()
)

print(f"\n===== Résultats {jour} =====")
print(f"Q1 - pages distinctes : {q1}")
print(f"Q2 - vues totales : {q2}")
print("Q3 - top 10 articles :")
for i, (titre, vues) in enumerate(q3, 1):
    print(f"  {i:2d}. {titre} : {vues}")
print("Q4 - vues par nombre de mots du titre :")
for n, vues in q4:
    print(f"  {n} mot(s) : {vues}")

sc.stop()
