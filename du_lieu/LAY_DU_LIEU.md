# HƯỚNG DẪN LẤY DỮ LIỆU

## 1. Thông tin đồ án

- Học phần: BFF4030
- Mã đề tài: RT02
- Tên đề tài: Hiệu năng xử lý khi quy mô tăng.

## 2. Nguồn dữ liệu và giấy phép

- Tên bộ dữ liệu: IBM Transactions for Anti Money Laundering (AML).
- Đơn vị phát triển: IBM Research.
- Nền tảng cung cấp: Kaggle.
- Tài khoản công bố: ealtman2019.
- Ngày tải dữ liệu: 30/11/2026.
- Tập dữ liệu sử dụng: HI-Small.
- Định dạng: CSV.
- Loại dữ liệu: Dữ liệu mô phỏng (Synthetic Data).
- Giấy phép: CDLA-Sharing-1.0.

Đường dẫn tải dữ liệu:

https://www.kaggle.com/datasets/ealtman2019/ibm-transactions-for-anti-money-laundering-aml

Trang thông tin chính thức của IBM:

https://github.com/IBM/AML-Data

Đường dẫn giấy phép:

https://spdx.org/licenses/CDLA-Sharing-1.0.html

Bộ dữ liệu được tạo từ mô hình mô phỏng hoạt động giao dịch giữa ngân hàng, cá nhân và doanh nghiệp. Đây không phải dữ liệu giao dịch của khách hàng thực tế.

Dữ liệu được sử dụng phục vụ mục đích học tập, nghiên cứu và đánh giá hiệu năng xử lý bằng PySpark.

Dữ liệu mẫu đi kèm đồ án được phân phối theo cùng giấy phép CDLA-Sharing-1.0.

## 3. Thông tin tệp dữ liệu gốc

- Tên tệp: HI-Small_Trans.csv.
- Dung lượng: 475.664.283 bytes.
- Dung lượng quy đổi: 475,66 MB.
- Số giao dịch: 5.078.345.
- Số cột: 11.
- Thời gian giao dịch: 01/09/2022 đến 18/09/2022.

Số dòng giao dịch không bao gồm dòng tiêu đề.

## 4. Hướng dẫn tải dữ liệu

Bước 1: Truy cập đường dẫn Kaggle tại mục 2.

Bước 2: Đăng nhập tài khoản Kaggle.

Bước 3: Tải tệp HI-Small_Trans.csv.

Bước 4: Giải nén nếu tệp tải về ở định dạng nén.

Bước 5: Đặt tệp HI-Small_Trans.csv vào thư mục data/ trong thư mục gốc của đồ án.

Cấu trúc thư mục dữ liệu ban đầu:

financial-transaction-data-analysis/
    data/
        HI-Small_Trans.csv

## 5. Tạo dữ liệu cho Notebook và Job chính
Mở Terminal tại thư mục gốc của đồ án, tức thư mục
chứa Notebook và script Job chính.

Người tái lập có thể đặt thư mục đồ án tại bất kỳ
vị trí phù hợp nào trên máy tính.

Di chuyển đến thư mục gốc của đồ án:

```bash
cd "/duong/dan/den/financial-transaction-data-analysis"
```

Thay đường dẫn trên bằng vị trí thực tế của đồ án.

Ví dụ, đường dẫn trên máy thực nghiệm của sinh viên:

```bash
cd ~/Downloads/financial-transaction-data-analysis
```

Kiểm tra thư mục làm việc:

```bash
pwd
ls -lh
```

Tạo các thư mục cần thiết nếu chưa tồn tại:

```bash
mkdir -p data ket_qua nhat_ky du_lieu
```

Các đường dẫn trong Notebook và Job chính được
thiết lập tương đối theo thư mục gốc của đồ án:

| Đường dẫn | Mục đích |
|---|---|
| ./data/ | Dữ liệu đầu vào |
| ./ket_qua/ | Bảng kết quả và hình vẽ |
| ./nhat_ky/ | Nhật ký thực thi |
| ./du_lieu/ | Hướng dẫn lấy dữ liệu và dữ liệu mẫu |

Đường dẫn ../.venv/bin/activate là vị trí môi trường
Python trên máy thực nghiệm của sinh viên.
Người tái lập có thể điều chỉnh đường dẫn này
phù hợp với môi trường Python trên máy của mình.

Không bắt buộc sử dụng đường dẫn tuyệt đối hoặc
tên tài khoản Ubuntu của sinh viên.

### 5.1. Tạo tập dữ liệu 25%

```bash
head -n 1269587 data/HI-Small_Trans.csv > data/HI-Small_25.csv
```

Tệp kết quả gồm 1.269.586 giao dịch và một dòng tiêu đề.

Tập dữ liệu này được sử dụng cho Notebook và Job chính.

### 5.2. Tạo tập dữ liệu 50%

```bash
head -n 2539173 data/HI-Small_Trans.csv > data/HI-Small_50.csv
```

Tệp kết quả gồm 2.539.172 giao dịch và một dòng tiêu đề.

Tập dữ liệu này được sử dụng trong Job chính.

### 5.3. Chuẩn bị tập dữ liệu 100%

Sử dụng trực tiếp tệp HI-Small_Trans.csv, gồm 5.078.345 giao dịch.

Không cắt giảm hoặc thay đổi nội dung dữ liệu gốc.

### 5.4. Kiểm tra số dòng

```bash
wc -l data/HI-Small_25.csv data/HI-Small_50.csv data/HI-Small_Trans.csv
```

### 5.5. Kiểm tra dung lượng

```bash
stat -c '%n: %s bytes' data/*.csv
```

## 6. Tổng hợp thông tin dữ liệu thực nghiệm

| Quy mô | Tên tệp | Số giao dịch | Dung lượng (bytes) | Dung lượng (MB) |
|---|---|---:|---:|---:|
| 25% | HI-Small_25.csv | 1.269.586 | 121.223.309 | 121,22 |
| 50% | HI-Small_50.csv | 2.539.172 | 239.460.437 | 239,46 |
| 100% | HI-Small_Trans.csv | 5.078.345 | 475.664.283 | 475,66 |

Quy ước: 1 MB = 1.000.000 bytes.

Các tập dữ liệu được cắt theo thứ tự dòng trong tệp CSV gốc, giữ nguyên dòng tiêu đề và không sử dụng phương pháp lấy mẫu ngẫu nhiên.

Tập dữ liệu 25% là phần đầu của tập 50%, trong khi tập 50% là phần đầu của tập 100%.

Phương pháp này giúp tạo các quy mô dữ liệu nhất quán và thuận tiện cho việc tái lập thực nghiệm. Tuy nhiên, các tập dữ liệu có thể khác nhau về thành phần giao dịch và phạm vi thời gian.

## 7. Phạm vi sử dụng dữ liệu

### 7.1. Notebook

Notebook sử dụng tập HI-Small_25.csv.

- Số giao dịch: 1.269.586.
- Số cấu hình thực nghiệm: 6.
- Số lần lặp mỗi cấu hình: 3.
- Tổng số lượt benchmark: 18.
- Tổng số phép kiểm chứng: 54.

### 7.2. Job chính

Job chính sử dụng cả ba quy mô dữ liệu:

- 25%: HI-Small_25.csv.
- 50%: HI-Small_50.csv.
- 100%: HI-Small_Trans.csv.

Mỗi quy mô thực hiện sáu cấu hình, mỗi cấu hình lặp lại ba lần.

- Tổng số lượt benchmark: 54.
- Tổng số phép kiểm chứng: 162.
- Số lượt warm-up: 3, không tính vào kết quả benchmark.

## 8. Hướng dẫn chạy Job chính
### 8.1. Chuẩn bị môi trường thực nghiệm

Môi trường sử dụng trong nghiên cứu:

- Hệ điều hành: Ubuntu Linux.
- RAM: 4 GB.
- CPU: 2 vCPU.
- Python: 3.12.3.
- Java: 11.
- Spark/PySpark: 3.5.9.
- JupyterLab.
- Spark Master: local[2].
- Driver Memory: 2 GB.
- Shuffle Partitions mặc định: 200.
- AQE: True.

Đối với máy chưa được cài đặt môi trường,
có thể thực hiện các bước sau trên Ubuntu.

Cài đặt Python và Java:

```bash
sudo apt update
sudo apt install -y python3 python3-venv python3-pip openjdk-11-jdk
```

Kiểm tra phiên bản:

```bash
python3 --version
java -version
```

Để tái lập sát với môi trường nghiên cứu,
nên sử dụng Python 3.12.3 và Java 11.

Mở Terminal tại thư mục gốc của đồ án,
tạo và kích hoạt môi trường Python:

```bash
python3 -m venv ../.venv
source ../.venv/bin/activate
```

Cài đặt các thư viện cần thiết:

```bash
python -m pip install --upgrade pip
python -m pip install pyspark==3.5.9 pandas matplotlib jupyterlab ipykernel
```

Kiểm tra môi trường:

```bash
python --version
spark-submit --version
python -m pip show pyspark pandas matplotlib jupyterlab
```

Nếu máy đã có môi trường Python và các thư viện
phù hợp thì không cần thực hiện lại bước cài đặt.

### 8.2. Thực hiện Job chính


Kích hoạt môi trường Python:

```bash
source ../.venv/bin/activate
```

Thiết lập môi trường:

```bash
export SPARK_LOCAL_IP=127.0.0.1
export PYSPARK_PYTHON="$VIRTUAL_ENV/bin/python"
export PYTHONUNBUFFERED=1
set -o pipefail
```

Tạo thư mục đầu ra nếu chưa tồn tại:

```bash
mkdir -p ket_qua nhat_ky
```

Chạy chương trình:

```bash
spark-submit \
  --master 'local[2]' \
  --driver-memory 2g \
  --conf spark.sql.shuffle.partitions=200 \
  --conf spark.sql.adaptive.enabled=true \
  benchmark_job.py \
  --input ./data \
  --output ./ket_qua \
  2>&1 | tee ./nhat_ky/job_chinh.log
```

Sau khi Job hoàn thành, mở Notebook và chạy lại theo hướng dẫn tại mục 6.5 của Notebook.

## 9. Dữ liệu mẫu

Tệp mau_1000_dong.csv được xuất từ bảng dữ liệu chính sau khi làm sạch tại quy mô 100%.

Thông tin tệp:

- Số dòng dữ liệu: 1.000.
- Số dòng bao gồm tiêu đề: 1.001.
- Số cột: 11.
- Định dạng: CSV.
- Mã hóa: UTF-8.

Tệp dữ liệu mẫu giữ nguyên cấu trúc của bảng sau làm sạch, bao gồm các cột định danh ngân hàng, tài khoản, thời gian, số tiền, loại tiền tệ, phương thức thanh toán và nhãn giao dịch.

## 10. Quy định lưu trữ và nộp bài

Không đính kèm dữ liệu gốc vào tệp ZIP nộp bài.

Thư mục du_lieu trong bài nộp chỉ gồm:

- LAY_DU_LIEU.md.
- mau_1000_dong.csv.

Người tái lập đồ án cần tự tải dữ liệu từ nguồn chính thức và chuẩn bị các tập dữ liệu theo hướng dẫn trong tài liệu này.


