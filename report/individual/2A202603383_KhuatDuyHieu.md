# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Khuất Duy Hiếu
- MSSV: 2A202603383
- Lớp: L3
- Repo bài nộp: `K5-L3L4-Track2-DAY18-KhuatDuyHieu-2A202603383-Data-Pipelines` (`git@ghub-personal:KhuatHieu/K5-L3L4-Track2-DAY18-KhuatDuyHieu-2A202603383-Data-Pipelines.git`)
- Commit được nộp: `4b5c5b9` (code bài làm và log kiểm thử) cùng commit báo cáo kế tiếp trên nhánh `main`
- Python, hệ điều hành và phiên bản dependency thực tế: Python `3.15.2`, OS `Linux-7.3.6-300.fc45.x86_64-x86_64-with-glibc2.44`, `pytest 8.4.2` (`pluggy 1.7.0`)

## 2. Tóm tắt cách làm

Bài làm hoàn thiện 7 hàm TODO trong [lab/src/template.py](../../lab/src/template.py) trên bộ engine mô phỏng cục bộ [lab/src/pipeline_engine.py](../../lab/src/pipeline_engine.py) và dữ liệu tổng hợp trong `lab/raw-data/`:

1. **Delete Visibility (M1):** Nạp 10 vận đơn seed vào `SourceDatabase` sau khi mở replication slot `logix_m1_slot` (`start_lsn=0`), cập nhật liên tiếp trạng thái cho `LX-HOP-001` và xóa cứng `LX-DEL-001`, rồi đối chiếu kết quả đọc batch (`extract_nightly_batch`) với luồng CDC (`read_cdc_events(..., include_tombstones=True)`).
2. **Transactional Outbox (M2):** Gói lệnh ghi bảng nghiệp vụ `cod_shipments` và bảng `outbox_events` trong cùng khối `with db.transaction():` để cùng commit hoặc cùng rollback khi phát sinh lỗi; mô phỏng `EventRouter` gửi message sang `LocalKafkaBroker` theo topic `logix.outbox.event.<aggregatetype>` với khóa `aggregateid` và headers `event_id`, `event_type`.
3. **Crash-and-Replay Proof (M3):** Cài đặt consumer `consume_batch_with_sink` đọc theo thứ tự LSN, xử lý an toàn tombstone (`value=None`), ghi sink trước khi commit offset (at-least-once) và tiêm `SimulatedCrashError` sau `crash_after_n=4` thông điệp. Chạy 4 lượt đối chứng độc lập trên `logix_cod_events.jsonl`: `merge` không crash (Golden), `merge` có crash/replay, `append` không crash (Baseline), `append` có crash/replay.
4. **Replication Slot Hygiene (M4):** Tạm dừng connector trên slot `logix_cod_slot`, ghi 12 sự kiện nhiễu vào bảng `audit_noise` (ngoài publication) để đo lag vượt ngưỡng `32.768` bytes, sau đó kiểm chứng hai hướng xử lý: `resume_connector` + `emit_heartbeat` (đưa lag về 0) và `drop_replication_slot` + `reclaim_wal` (giải phóng toàn bộ WAL bị giữ).
5. **Schema Evolution `BACKWARD` (M5):** Kiểm tra schema mới so với phiên bản mới nhất trên `LocalSchemaRegistry`: chấp nhận thêm trường mới có `default` (hoặc optional) và từ chối trường bắt buộc thiếu `default` hoặc đổi `type` của trường cũ.

**Giới hạn mô phỏng:** `SourceDatabase`, `LocalKafkaBroker`, `CodSinkTable` và `LocalSchemaRegistry` chạy hoàn toàn trong RAM bằng SQLite và Python stdlib. Cơ chế WAL, replication slot, MD5 key partitioning, và quy tắc `BACKWARD` là mô hình giảng dạy đã giản lược, không thay thế vận hành PostgreSQL logical decoding (`pgoutput`), Debezium Connect, Kafka KRaft hoặc Schema Registry production.

## 3. Kết quả và bằng chứng

- **Code bài làm:** [lab/src/template.py](../../lab/src/template.py)
- **Kiểm tra file khóa:** `python lab/tools/check_frozen.py` → `FROZEN OK: 17/17 protected files match.`
- **Log tự kiểm chính thức:**
  - Core M1–M5: [lab/results/pytest-core.txt](../../lab/results/pytest-core.txt) (`10 passed in 0.02s`)
  - Edge cases & FROZEN: [lab/results/pytest-edge.txt](../../lab/results/pytest-edge.txt) (`18 passed in 0.18s`)

### M1 — Delete Visibility

- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m1 -q` (`2 passed` trong [pytest-core.txt](../../lab/results/pytest-core.txt)).
- **Hành vi & số liệu quan sát được:**
  - `extract_nightly_batch(since_ts_ms=0)` trả về `9` vận đơn (`LX-1001`..`LX-1008`, `LX-HOP-001`): `batch_saw_delete = False` (mất dấu `LX-DEL-001` đã hard-delete) và `batch_saw_intermediate_failed = False` (chỉ thấy trạng thái cuối `COD_COLLECTED` của `LX-HOP-001`).
  - `read_cdc_events("logix_m1_slot", include_tombstones=True)` ghi nhận đủ lịch sử `cdc_hop_statuses = ["CREATED", "IN_TRANSIT", "DELIVERY_FAILED", "COD_COLLECTED"]`, `1` sự kiện xóa (`op="d"`, `lsn=14`, `after=None`, `before.shipment_id="LX-DEL-001"`), và `1` tombstone (`key="LX-DEL-001"`, `value=None`).
- **Giải thích:** Batch chỉ truy vấn snapshot hiện tại nên bỏ sót bản ghi đã xóa vật lý và các trạng thái trung gian bị ghi đè. Log-based CDC đọc từ WAL giữ lại toàn bộ biến đổi theo LSN; khi `op="d"`, ngoài sự kiện chứa `before`, Debezium phát thêm bản ghi tombstone (`value=None`) để phục vụ log compaction, nên consumer bắt buộc kiểm tra `value is not None` trước khi truy cập payload.

### M2 — Transactional Outbox

- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m2 -q` (`3 passed` trong [pytest-core.txt](../../lab/results/pytest-core.txt)).
- **Hành vi & giải thích:**
  - `write_order_and_outbox_atomic`: Khi `fail_after_order=False`, hàm trả về `True`, ghi đủ 1 dòng vào `cod_shipments` và 1 dòng vào `outbox_events` (`aggregateid == shipment_id`). Khi `fail_after_order=True`, `RuntimeError` phát sinh giữa hai thao tác khiến `with db.transaction():` thực hiện `ROLLBACK`, cả hai bảng đều còn `0` dòng (không sinh bản ghi mồ côi / lỗi dual write).
  - `route_outbox_event`: Tạo topic `logix.outbox.event.<aggregatetype>` (ví dụ `logix.outbox.event.Shipment`), gán Kafka `key = str(outbox_record["aggregateid"])`, parse `payload` thành JSON dict và đính kèm headers `{"event_id": ..., "event_type": ...}`. Nhờ khóa là `aggregateid`, mọi sự kiện của cùng một vận đơn luôn đi vào cùng một partition theo thứ tự phát sinh.

### M3 — Crash-and-Replay Proof

- **Lệnh kiểm tra:**
  - Core: `python lab/tools/test_lab.py lab/tests/autograder -k m3 -q` (`2 passed` trong [pytest-core.txt](../../lab/results/pytest-core.txt)).
  - Edge cases: `python lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q` (các test stale LSN, tombstone-only, multiple crashes với `crash_after_n=2` và `8`, delete watermark, append baseline control đều `PASSED` trong [pytest-edge.txt](../../lab/results/pytest-edge.txt)).
- **Kết quả 4 lượt đối chứng trên `lab/raw-data/logix_cod_events.jsonl` (14 thông điệp, có sẵn `LX-2003` bị xóa + tombstone và duplicate retry `LX-2002` tại `lsn=109`):**

| Lượt chạy | Crash (`crash_after_n`) | Số dòng (`count`) | Tổng COD (VND) | SHA-256 | Kết luận |
|---|---|---:|---:|---|---|
| 1. Merge không crash (Golden) | Không | `5` | `2.650.000` | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` | Chuẩn đối chiếu |
| 2. Merge có crash & replay | `4` | `5` | `2.650.000` | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` | `merge_matches_golden = True` |
| 3. Append không crash (Baseline) | Không | `12` | `7.850.000` | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` | Lệch sẵn do bản chất append |
| 4. Append có crash & replay | `4` | `16` | `10.900.000` | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` | `append_corrupted = True`, `replay_extra_rows = 4` |

- **Phân tích tách biệt sai số do kiểu sink và sai số do replay:**
  - Ngay cả khi **không crash**, Append Baseline đã có `12` dòng và `7.850.000` VND (chênh `+7` dòng và `+5.200.000` VND so với Golden) vì mọi event `c`/`u` (gồm cả event retry `lsn=109` của `LX-2002`) đều bị chèn thêm thành dòng mới và event `op="d"` của `LX-2003` bị bỏ qua.
  - Khi **crash sau 4 thông điệp trước lúc commit offset**, cả 4 thông điệp đầu được replay lại: Append tăng từ `12` lên `16` dòng (`replay_extra_rows = 4`, tổng COD tăng thêm `3.050.000` VND thành `10.900.000` VND). Ngược lại, Merge sink dùng upsert theo `shipment_id` với kiểm tra LSN đơn điệu (`excluded.last_lsn >= cod_settlement.last_lsn`) và lưu `_delete_lsn` watermark nên bỏ qua an toàn các bản ghi trùng hoặc cũ hơn, khớp 100% Golden Run cả số dòng, tổng tiền và SHA-256.

### M4 — Replication Slot Hygiene

- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m4 -q` (`1 passed` trong [pytest-core.txt](../../lab/results/pytest-core.txt)).
- **Hành vi & số liệu quan sát được:**
  - Sau khi `pause_connector("logix_cod_slot")` và ghi `noise_writes = 12` vào bảng `audit_noise` (không nằm trong publication), lag đo được là `lag_while_paused_bytes = 50.918` bytes (`> 32.768` bytes → `alert_triggered = True`).
  - **Phục hồi A (Heartbeat):** `resume_connector` + `emit_heartbeat` (tại `heartbeat_lsn = 13`) cập nhật `confirmed_flush_lsn` vượt qua các WAL nhiễu, đưa `lag_after_heartbeat_bytes = 0`.
  - **Phục hồi B (Drop slot):** `drop_replication_slot` + `reclaim_wal()` thu hồi `reclaimed_wal_entries = 13` entries và đưa `retained_wal_after_drop_bytes = 0`.

### M5 — Schema Evolution BACKWARD

- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m5 -q` (`2 passed` trong [pytest-core.txt](../../lab/results/pytest-core.txt)).
- **Kết quả kiểm tra trên `lab/raw-data/schema_versions.json` (`subject = "logix.public.cod_shipments-value"`):**
  - `v1_baseline`: `compatible = True`, `registered_version = 1`.
  - `v2_additive_with_default`: thêm `cod_fee_vnd` (`type: int`, `required: false`, `default: 0`) → `compatible = True`, `registered_version = 2`, `breaking_fields = []`.
  - `v3_breaking_required_no_default`: thêm `customs_clearance_code` (`type: string`, `required: true`, không có `default`) → `compatible = False`, `registered_version = None`, `breaking_fields = ["customs_clearance_code"]` (lý do: dữ liệu producer cũ không cung cấp giá trị cho trường bắt buộc mới).
  - `v4_breaking_type_change`: đổi kiểu `cod_amount_vnd` từ `'int'` sang `'string'` → `compatible = False`, `registered_version = None`, `breaking_fields = ["cod_amount_vnd"]` (lý do: thay đổi kiểu dữ liệu trường đã có).

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

- Đã đọc đối chiếu các file cấu hình tham khảo trong `docs/references/docker/` (không chạy cụm Docker thật, không yêu cầu log pytest stretch):
  - [docker-compose.yml](../../docs/references/docker/docker-compose.yml): dùng `postgres:18` bật `wal_level=logical` và giới hạn giữ WAL `max_slot_wal_keep_size=2GB` (tương ứng phần giữ WAL ở M4), kết hợp `apache/kafka:4.3.0` chạy chế độ KRaft không cần ZooKeeper và `debezium/connect:3.7.0.Final`.
  - [debezium-postgres-connector.json](../../docs/references/docker/debezium-postgres-connector.json): cấu hình `plugin.name: pgoutput`, `publication.name: logix_pub`, `slot.name: logix_cod_slot`, `tombstones.on.delete: true`, `heartbeat.action.query` (tương ứng `emit_heartbeat` ở M4) và SMT `io.debezium.transforms.outbox.EventRouter` áp dụng riêng cho `logix.public.outbox_events` (tương ứng `route_outbox_event` ở M2).
  - [dbt_fct_cod_settlement.sql](../../docs/references/docker/dbt_fct_cod_settlement.sql): dùng `incremental_strategy='merge'` với `unique_key='shipment_id'`, `on_schema_change='append_new_columns'` để nhận cột additive an toàn (liên hệ M5), lọc `where op is not null` để bỏ qua bản ghi tombstone từ Kafka, và lấy `row_number() over (partition by shipment_id order by lsn desc, ts_ms desc)` để khử trùng lặp và giữ trạng thái LSN mới nhất trước khi merge (liên hệ M3).

## 4. Quyết định kỹ thuật

- **Quyết định chọn thực hiện (M3 — At-least-once commit order & xử lý tombstone):**
  - Trong `consume_batch_with_sink` ([lab/src/template.py](../../lab/src/template.py#L176-L241)), offset của các partition (`next_offsets[msg.partition] = msg.offset + 1`) chỉ được ghi nhận trong biến tạm và chỉ gọi `broker.commit_offset(...)` **sau khi** vòng lặp xử lý toàn bộ batch kết thúc mà không ném `SimulatedCrashError`. Đồng thời, bản ghi tombstone (`msg.value is None`) vẫn được tính vào `processed_count` và `next_offsets` nhưng bỏ qua bước ghi xuống sink.
  - **Đầu vào / Đầu ra:** Đầu vào là danh sách `KafkaMessage` chưa commit được sắp theo LSN (`poll_ordered_by_lsn`); đầu ra là bảng `CodSinkTable` đã cập nhật và offset mới được commit (hoặc ném `SimulatedCrashError` giữ nguyên offset cũ nếu gặp `crash_after_n`).
  - **Đánh đổi:** Cách làm này đảm bảo không mất dữ liệu khi consumer sập giữa chừng (*at-least-once*), nhưng đánh đổi bằng việc các thông điệp trước điểm crash sẽ bị gửi lại khi replay. Do đó phía sink bắt buộc phải idempotent (`mode="merge"` với monotonic LSN guard và `_delete_lsn` watermark), thay vì `mode="append"` sẽ bị phình dữ liệu.
  - **Khác biệt với production:** Trên Kafka Connect / Debezium thật, offset được commit định kỳ bất đồng bộ và việc xử lý nhiều partition song song không đảm bảo thứ tự LSN toàn cục xuyên partition (chỉ đảm bảo FIFO trong cùng partition/key). Ở bài lab cục bộ, `poll_ordered_by_lsn` gom các partition theo LSN để minh họa thuần túy cơ chế crash/replay và idempotency.

## 5. Khó khăn và cách xử lý

- **Xử lý bản ghi tombstone (`value = None`) ở M1 và M3:** Nếu truy cập trực tiếp `evt["value"]["op"]` hoặc `msg.value.get("op")` mà chưa kiểm tra `value is not None`, chương trình sẽ gặp `TypeError` khi gặp bản ghi tombstone của `LX-DEL-001` (M1) hoặc `LX-2003` (M3). Đã xử lý bằng nhánh tách riêng `tombstone_events` trước khi đọc payload ở M1 và nhánh `if envelope is not None:` ở M3, sau đó kiểm chứng lại bằng test `test_tombstone_only_batch_does_not_crash_consumer`.
- **Phân biệt sai lệch của `append` trước và sau replay ở M3:** Ban đầu dễ quy toàn bộ chênh lệch giữa `append` (`16` dòng) và `golden` (`5` dòng) là do crash/replay. Qua việc bổ sung lượt đối chứng `append` không crash (`12` dòng, `7.850.000` VND), xác định được chính xác `7` dòng sai lệch đến từ bản chất append (lưu cả `u`, duplicate `lsn=109`, không xóa `LX-2003`) và `replay_extra_rows = 4` dòng đến trực tiếp từ replay sau crash.
- **Thứ tự tạo replication slot ở M1:** Cần gọi `db.create_replication_slot("logix_m1_slot", start_lsn=0)` trước khi nạp seed; nếu tạo sau khi insert mà không đặt `start_lsn=0`, `read_cdc_events` sẽ bỏ sót các WAL đã ghi trước đó.

## 6. Tự đánh giá và sử dụng AI

- **Đối chiếu theo [docs/RUBRIC.md](../../docs/RUBRIC.md):**
  - **CP1 / M1 (15đ):** Đạt — `run_delete_visibility_drill` chạy đúng, pass 2/2 test M1.
  - **CP2 / M2 (20đ):** Đạt — `write_order_and_outbox_atomic` và `route_outbox_event` pass 3/3 test M2.
  - **CP3 / M3 (35đ):** Đạt — `consume_batch_with_sink` và `run_crash_and_replay_proof` pass 2/2 test autograder M3 và các edge cases trong `test_edge_cases.py`, đáp ứng cả hai tiêu chí merge khớp golden và phát hiện sai số append + replay.
  - **CP4 / M4 (15đ):** Đạt — `run_slot_hygiene_drill` pass 1/1 test M4.
  - **CP5 / M5 (15đ):** Đạt — `check_schema_evolution_backward` pass 2/2 test M5.
  - **FROZEN & toàn bộ kiểm thử:** `check_frozen.py` đạt `17/17`, `pytest-core.txt` đạt `10/10`, `pytest-edge.txt` đạt `18/18` (tổng dự kiến tự đánh giá: **100/100** điểm chính, chờ đối chiếu code và vấn đáp với TA).
- **Sử dụng AI:**
  - Sử dụng trợ lý AI để tổng hợp bản nháp báo cáo từ code và log đã chạy sẵn trong repo, đối chiếu lại với yêu cầu của [docs/SUBMISSION.md](../../docs/SUBMISSION.md) và [docs/RUBRIC.md](../../docs/RUBRIC.md).
  - Việc tự kiểm chứng: tự chạy lại `check_frozen.py`, `lab/src/template.py`, kiểm tra từng test trong `pytest-core.txt` và `pytest-edge.txt`, rà soát và chỉnh sửa nội dung báo cáo trước khi commit nộp bài.

## 7. Tài liệu tham khảo

- Tài liệu hướng dẫn và quy định trong repo: [docs/student_guide.md](../../docs/student_guide.md), [docs/CHECKPOINTS.md](../../docs/CHECKPOINTS.md), [docs/RUBRIC.md](../../docs/RUBRIC.md), [docs/RULES.md](../../docs/RULES.md), [docs/SUBMISSION.md](../../docs/SUBMISSION.md), [docs/references/README.md](../../docs/references/README.md).
- Tài liệu kỹ thuật tham khảo được dẫn trong repo:
  - PostgreSQL Logical Decoding: https://www.postgresql.org/docs/current/logicaldecoding-explanation.html
  - Debezium Outbox Event Router: https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html
