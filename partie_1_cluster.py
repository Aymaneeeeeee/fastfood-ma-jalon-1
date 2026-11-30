from common import save_metrics, session


def main():
    spark = session("FastFood J1 - Partie 1 - Cluster")
    try:
        sc = spark.sparkContext
        parallelism = sc.defaultParallelism
        total = sc.parallelize(range(1, 101), parallelism).sum()
        assert total == 5050
        results = {
            "version": spark.version,
            "master": sc.master,
            "appName": sc.appName,
            "applicationId": sc.applicationId,
            "defaultParallelism": parallelism,
            "test_somme_1_a_100": total,
        }
        for key, value in results.items():
            print(f"{key} = {value}")
        save_metrics("partie_1.json", results)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
