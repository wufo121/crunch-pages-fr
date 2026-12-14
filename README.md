# crunch

Job PySpark (API RDD) sur les pages vues de Wikipédia FR.

```
python telecharger.py 20261101
docker compose -f docker-compose.1w.yml up -d
docker exec crunch-spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 /work/jobs/pages_fr.py 20261101
```

`jobs/pages_fr.py` répond aux 4 questions : pages distinctes, vues totales,
top 10 des articles, vues par nombre de mots du titre.
