# Run the transaction benchmark

[Results and charts](results/README.md) · [Report in Vietnamese](reports/benchmark-report.pdf)

The reported environment was Ubuntu, 2 vCPU, 4 GB RAM, Java 11 and Python 3.12.3. Run the commands from the repository root in Bash with Java installed. Download [IBM AML HI-Small](https://www.kaggle.com/datasets/ealtman2019/ibm-transactions-for-anti-money-laundering-aml) separately and place HI-Small_Trans.csv in data/ before the head commands. See the [data guide](du_lieu/LAY_DU_LIEU.md) for licensing and checks.

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
mkdir -p data ket_qua nhat_ky du_lieu
head -n 1269587 data/HI-Small_Trans.csv > data/HI-Small_25.csv
head -n 2539173 data/HI-Small_Trans.csv > data/HI-Small_50.csv
export SPARK_LOCAL_IP=127.0.0.1
export PYSPARK_PYTHON="$VIRTUAL_ENV/bin/python"
set -o pipefail
spark-submit --master 'local[2]' --driver-memory 2g --conf spark.sql.shuffle.partitions=200 --conf spark.sql.adaptive.enabled=true benchmark_job.py --input ./data --output ./ket_qua 2>&1 | tee ./nhat_ky/job_chinh.log
```

Check for 162 successful validations from 54 runs before starting `jupyter lab analysis.ipynb`. Restart the kernel and run all cells. The notebook runs 18 additional benchmarks and 54 checks, then reads the main job outputs. The original job took about 82 minutes. Timings vary by machine.

This portfolio copy clears notebook outputs and replaces the original student identifier and submission filenames. The archived results come from the original experiment. Keep source data, generated samples, logs and local outputs out of public commits.
