"""
sampling.py — Lấy mẫu tất định theo khoá, dùng chung cho stream, batch, features, K-means.

Một khoá thuộc mẫu khi xxhash64(khoá) mod 100 < fraction × 100. Khác với
DataFrame.sample() (ngẫu nhiên theo từng partition):
  - chạy lại, phát lại hay đổi số partition vẫn chọn đúng các khoá cũ;
  - lấy mẫu hai lần cùng fraction cho cùng một tập (không thành fraction²);
  - mẫu 25% nằm trọn trong mẫu 50%, so sánh giữa các tỷ lệ là so trên cùng khách.
Nhánh events của stream dùng đúng hàm này với event_id.
"""

from pyspark.sql import Column
from pyspark.sql import functions as F

BUCKETS = 100


def bucket_limit(fraction: float) -> int:
    """Số bucket (trên 100) thuộc mẫu. round: 0.29 × 100 = 28.999… phải ra 29."""
    if not 0.0 < fraction <= 1.0:
        raise ValueError(f"fraction phải trong (0, 1], nhận {fraction}")
    return int(round(fraction * BUCKETS))


def in_sample(col: str, fraction: float) -> Column:
    """
    Điều kiện lọc: khoá `col` nằm trong mẫu `fraction`. Ép khoá về long trước khi
    băm: xxhash64 của INT và BIGINT khác nhau, mà cùng một user_id là INT khi đọc
    CSV (inferSchema) nhưng BIGINT khi đọc PostgreSQL.
    """
    return F.pmod(F.xxhash64(F.col(col).cast("long")), F.lit(BUCKETS)) < bucket_limit(fraction)


def hash_sample(df, col: str, fraction: float):
    """df nếu fraction = 1, ngược lại chỉ các dòng có khoá thuộc mẫu."""
    return df if fraction >= 1.0 else df.filter(in_sample(col, fraction))


def output_name(name: str, fraction: float) -> str:
    """
    Bảng / thư mục kết quả. fraction < 1 là chạy đo thử: ghi sang <name>_sample để
    không đè kết quả đầy đủ mà dashboard đang dùng.
    """
    return name if fraction >= 1.0 else f"{name}_sample"
