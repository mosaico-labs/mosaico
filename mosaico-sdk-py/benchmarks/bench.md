# Benchmark results

Run of 2026-12-07 on an Apple M5 (10 cores, 24 GB), macOS 27.2, Python 3.15.2, SDK 0.10.0, against mosaicod 0.10.0 (release build, `info` logging) on the same machine.

- Median of 3 rounds, after 1 warm-up round. The latency cases run as many rounds as pytest-benchmark chooses (163 to 676 here).
- Rows are the total of a case, split among its topics: `imu-8topics-10k` writes 1,250 rows to each topic.
- `imu` rows use the IMU ontology; `ticks` rows use a small ontology of the suite, with two `uint32` and one `uint64`.
- `png` and `jpeg` are 1,000 frames of 640×480. `test_push` includes the PNG encoding of the SDK; the `jpeg` frames are already compressed.
- `test_push` builds the rows and pushes them one at a time; `test_push_batch` pushes Arrow batches built beforehand. `test_read_windows` reads 50 time windows of the 100k sequence; `test_decode_png` decodes 100 frames read beforehand.

| Case | Rows | Median (ms) | Rows/s |
|---|---:|---:|---:|
| `test_push[imu-10k]` | 10,000 | 650 | 15.4k |
| `test_push[imu-100k]` | 100,000 | 6,430 | 15.6k |
| `test_push[ticks-10k]` | 10,000 | 144 | 69.5k |
| `test_push[ticks-100k]` | 100,000 | 1,360 | 73.5k |
| `test_push[png]` | 1,000 | 4,820 | 207 |
| `test_push[jpeg]` | 1,000 | 291 | 3.43k |
| `test_push[imu-8topics-10k]` | 10,000 | 755 | 13.2k |
| `test_push_batch[imu-1M]` | 1,000,000 | 1,060 | 947k |
| `test_push_batch[ticks-1M]` | 1,000,000 | 73.3 | 13.6M |
| `test_push_batch[jpeg]` | 1,000 | 270 | 3.70k |
| `test_read_topic[imu-10k]` | 10,000 | 279 | 35.9k |
| `test_read_topic[imu-100k]` | 100,000 | 2,700 | 37.1k |
| `test_read_topic[ticks-10k]` | 10,000 | 44.9 | 223k |
| `test_read_topic[ticks-100k]` | 100,000 | 386 | 259k |
| `test_read_topic[png]` | 1,000 | 569 | 1.76k |
| `test_read_topic[jpeg]` | 1,000 | 62.6 | 16.0k |
| `test_read_windows[imu-100k]` | 42,889 | 1,510 | 28.3k |
| `test_read_sequence[imu-4topics-100k]` | 100,000 | 2,790 | 35.8k |
| `test_read_sequence[imu-16topics-100k]` | 100,000 | 2,870 | 34.8k |
| `test_decode_png` | 100 | 495 | 202 |
| `test_dataframe_extractor[imu-4topics-100k]` | 100,000 | 192 | 520k |

| Case | Median (µs) |
|---|---:|
| `test_connect` | 405 |
| `test_open_topic` | 3,050 |
| `test_first_message` | 5,620 |
| `test_query[metadata]` | 922 |
| `test_query[data]` | 2,370 |
