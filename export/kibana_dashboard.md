# Dashboard Kibana

## Các trang dashboard (tạo bằng `make dashboard`)

Chạy `make export` trước, rồi `make dashboard`. Mỗi trang có thanh điều hướng ở đầu.

| Trang | Địa chỉ | Nội dung |
|---|---|---|
| Tổng quan | `/app/dashboards#/view/thelook-overview` | Doanh thu, số đơn, giá trị TB/đơn, khách mua (kèm đường xu hướng, so cùng kỳ); doanh thu so năm trước; nhóm khách, top danh mục, tỷ lệ chuyển đổi |
| Kinh doanh | `/app/dashboards#/view/thelook-business` | Xu hướng tháng, treemap ngành hàng → danh mục, quốc gia, thương hiệu, bản đồ nhiệt tỷ lệ trả, kênh đến, nhóm khách |
| Kho hàng | `/app/dashboards#/view/thelook-inventory` | Tỷ lệ bán, vốn tồn, biên lãi gộp, tuổi tồn kho theo nhóm ngày, phân bố theo kho và danh mục |
| Khách hàng | `/app/dashboards#/view/thelook-segments` | Các ô nhóm khách (hiện 6 nhóm), bản đồ nhiệt đặc điểm, gợi ý hành động, chân dung, khách chi tiêu cao, silhouette |
| Hành vi và tỷ lệ chuyển đổi | `/app/dashboards#/view/thelook-behavior` | Chuyển đổi phiên → xem → giỏ → mua, chuyển đổi theo kênh và theo tháng, hành vi theo nhóm |
| Vận hành | `/app/dashboards#/view/thelook-ops` | Đèn trạng thái, đồng hồ độ trễ, tồn đọng, executor, micro-batch gần nhất; làm mới 10 giây |
| Chất lượng dữ liệu | `/app/dashboards#/view/thelook-quality` | Thiếu / thừa / lệch / trùng, đối soát raw với mart, lý do bị loại, độ tươi |
| Hiệu năng | `/app/dashboards#/view/thelook-perf` | Thông lượng, độ trễ theo tải, thời gian theo % dữ liệu, 1 và 2 worker, speedup theo cỡ dữ liệu |

Tương tác:

- **Ô lọc** ở đầu trang (trừ trang Chất lượng dữ liệu).
- **Bấm vào biểu đồ** để lọc cả trang; xoá bộ lọc bằng dấu × ở nhãn phía trên.
- **Chuyển trang giữ bộ lọc (drilldown):** bấm vào đèn trạng thái, top danh mục, nhóm khách, tỷ lệ chuyển đổi
  (trang Tổng quan), ô nhóm khách (trang Khách hàng) hoặc biểu đồ nhóm khách (trang Kinh doanh),
  rồi chọn "Xem ...".
- Bản đồ nhiệt đặc điểm, silhouette và vài biểu đồ đọc dữ liệu đã tổng hợp nên không đổi theo bộ lọc.

Index dùng thêm cho các trang mới:

| Index | Một document | Ghi chú |
|---|---|---|
| `customer_segments` | một cụm | thêm `segment_name`, `customer_share`, `revenue_share`, `avg_return_rate`, `avg_views` |
| `segment_features` | một (cụm, đặc trưng) | `zscore` của trung bình cụm |
| `customer_profile` | một khách | 8 đặc trưng, cụm, khoảng cách tới tâm, tuổi, giới tính, quốc gia, kênh đến, danh mục mua nhiều nhất |
| `kmeans_silhouette` | một giá trị k | từ `data/perf/kmeans_silhouette_1.0.json` |
| `sales_monthly` | một tháng | doanh thu thuần, số đơn, giá trị TB/đơn, tỷ lệ huỷ / trả, số khách mua |
| `kpi_summary` | một document | 12 tháng tính đến ngày có đơn mới nhất, so với 12 tháng trước |
| `order_items` | một món hàng (~182.000) | danh mục, thương hiệu, ngành hàng, quốc gia, kênh đến, nhóm khách |
| `inventory_items` | một đơn vị nhập kho (~490.705) | kho phân phối, danh mục, giá vốn, trạng thái bán, tuổi tồn kho |
| `system_health` | một hạng mục kiểm tra | chụp lúc export |
| `stream_progress` | một lần ghi tiến độ của một query | từ `data/perf/stream_progress.jsonl`, driver stream ghi |
| `funnel` | một tổ hợp tháng × kênh × loại khách (`level`: cell hoặc step) | từ bảng `funnel_sessions` (`make funnel`) |
| `behavior_monthly` | một tháng | từ `fact_user_day` |
| `behavior_segment` | một phân khúc | hành vi trung bình trên mỗi khách có hoạt động |
| `dq_reconciliation` | một topic | từ `make quality` |
| `dq_rejections` | một (topic, lý do) | lý do đầu tiên vi phạm, theo thứ tự stream lọc |
| `data_freshness` | một nguồn / kết quả | 🟢 trong 24 giờ, 🟡 trong 7 ngày, 🔴 lâu hơn; tính tại lúc export |

Định nghĩa dùng trên hai trang Tổng quan và Kinh doanh (tính trực tiếp từ `order_items`):

- Doanh thu thuần: tổng `sale_price`, bỏ món Cancelled và món đã trả.
- Số đơn, số khách: đếm `order_id` / `user_id` khác nhau, bỏ đơn huỷ. Elasticsearch đếm **xấp xỉ**
  (sai khoảng dưới 2%), nên lệch nhẹ so với `kpi_summary` hoặc đếm trong PostgreSQL.
- Tỷ lệ huỷ: món bị huỷ / mọi món. Tỷ lệ trả: món bị trả / món không huỷ.
- So cùng kỳ: cùng khoảng thời gian lùi một năm.

Đèn trạng thái: "Stream đang chạy" hỏi Spark master (`SPARK_UI`); độ trễ lấy micro-batch cuối trong
`stream_metrics.jsonl` (đạt ≤ 30 giây, chậm ≤ 60 giây, trên đó là quá tải) nên có thể là số của lần
chạy cũ — xem cột ngày; Kafka tồn đọng cộng số bản ghi chưa lấy ở lần ghi cuối của từng query
(đã bắt kịp ≤ 10.000, đang đuổi ≤ 100.000).

Đối soát: "phải có trong mart" là số khoá hợp lệ khác nhau trong raw, với events chỉ tính phần lọt
mẫu (`SAMPLE_FRACTION`). "Thiếu" là khoá phải có mà mart không có; "thừa" là khoá trong mart không
có bản tin hợp lệ nào trong raw; "lệch" (chỉ orders) là món hàng mà user, trạng thái hoặc giá khác
mọi bản tin raw. Raw chỉ chứa những gì Kafka còn giữ khi nhánh raw đọc.
Ghi mới / trùng lấy từ field `new_rows` mà stream ghi cho mỗi micro-batch.

Độ trễ tính từ lúc producer phát (`emitted_at`). Nếu stream đọc lại dữ liệu cũ nằm trong Kafka thì
"độ trễ" gồm cả thời gian dữ liệu nằm chờ, không phản ánh tốc độ xử lý. Muốn bỏ qua dữ liệu cũ khi
mart đã có đủ: chuyển `checkpoints/events` và `checkpoints/orders` sang chỗ khác, rồi
`MART_STARTING_OFFSETS=latest make stream`. Dữ liệu bị bỏ qua sẽ không vào mart.

Tỷ lệ chuyển đổi: mỗi phiên là một đơn vị, bước sau chỉ tính khi đã qua bước trước. Tính từ tầng raw vì mart bỏ
phiên ẩn danh. Trong dữ liệu mô phỏng TheLook, mọi phiên đăng nhập đều có mua, còn phiên ẩn danh
không bao giờ mua.

Tên nhóm được đặt tự động theo đặc điểm trung bình so với mức chung (hàm `name_segments` trong
`to_es.py`): tỷ lệ trả từ 50% là "Hay trả hàng"; gần như chưa mua là "Chưa mua / ít hoạt động";
chi tiêu gấp 4 lần là "VIP"; chi khá và số đơn gấp đôi là "Mua đều"; chi khá và lượt xem gấp 3 là
"Xem nhiều, ít đơn"; còn lại là "Giá trị cao" hoặc "Phổ thông". Chạy lại K-means ra số nhóm khác
thì tên vẫn theo các quy tắc này.
Tải đưa vào trên trang hiệu năng = tốc độ phát × 2 topic; throughput đếm bản ghi đọc từ Kafka (trước khi lấy mẫu nhánh events; mặc định 100%, bộ đo 08/12 dùng 20%).
