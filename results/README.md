# PySpark benchmark results

Which configuration was fastest as the dataset grew? On a two-vCPU machine, the fastest configuration changed from eight shuffle partitions at 25% of the data to two at full scale. Both ran without caching.

| Input rows | Fastest configuration | Mean runtime |
|---:|---|---:|
| 1,269,586 | C3 | 16.08 s |
| 2,539,172 | C2 | 34.41 s |
| 5,078,345 | C1 | 69.23 s |

![Runtime by configuration and data volume](../visualizations/scaling.png)

[Benchmark CSV](benchmark.csv) reproduces Table 8 of the [Vietnamese report](../reports/benchmark-report.pdf) covering 54 main-job runs. The notebook added 18 separate runs. Timing depends on the hardware and workload. See also [partition comparison](../visualizations/partition.png) and [cache costs](../visualizations/cache.png).

The report omits the original cover and replaces student identifiers with generic names. Appendix B describes the original setup. [Run the source files](../RUN.md) with a separate download of the dataset.
