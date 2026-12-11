import os
import urllib.request

MVN = os.environ["MVN"]
JARS = os.environ["SPARK_JARS_DIR"]
SV, SC, PG = os.environ["SPARK_VERSION"], os.environ["SCALA_VERSION"], os.environ["PG_JDBC_VERSION"]

PATHS = [
    f"org/apache/spark/spark-sql-kafka-0-10_{SC}/{SV}/spark-sql-kafka-0-10_{SC}-{SV}.jar",
    f"org/apache/spark/spark-token-provider-kafka-0-10_{SC}/{SV}/spark-token-provider-kafka-0-10_{SC}-{SV}.jar",
    "org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar",
    "org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar",
    f"org/postgresql/postgresql/{PG}/postgresql-{PG}.jar",
]

for path in PATHS:
    dest = os.path.join(JARS, os.path.basename(path))
    urllib.request.urlretrieve(f"{MVN}/{path}", dest)
    os.chmod(dest, 0o644)
    print("downloaded", dest)
