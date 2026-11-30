# Fixture provenance

Small, stream-cut samples of public cluster-utilisation traces for the simulator.
All fetched **2026-09-21 (approx. 10:58–11:10 UTC)** from the locations below. No full
archive was downloaded; each sample was produced by streaming a prefix (or one small
part file) and filtering in Python. Sampling scripts used only the standard library
(`csv`, `gzip`, `random`). Random choices use `random.Random(0)` over a sorted id list,
so they are reproducible.

| file | bytes | rows (excl. header) | distinct machines/VMs | time span |
|---|---|---|---|---|
| `alibaba2018_machine_usage_sample.csv` | 396,651 | 10,813 | 20 machines | `time_stamp` 86,400–172,790 s (trace day 2 of 8, i.e. 24 h) |
| `azure2019_vm_cpu_sample.csv` | 25,421 | 200 | 20 VMs | `timestamp` 0–2,700 s (10 five-minute slices, 50 min) |
| `google2011_task_usage_sample.csv` | 587,190 | 3,829 | 20 machines | `start_time` 600–5,548 s (all of part-00000, ~1.4 h) |

---

## 1. Alibaba cluster-trace-v2018 — `alibaba2018_machine_usage_sample.csv`

**Source.** <https://github.com/alibaba/clusterdata/tree/master/cluster-trace-v2018>.
Data object (URL taken from `cluster-trace-v2018/fetchData.sh` in that repo):
`http://aliopentrace.oss-cn-beijing.aliyuncs.com/v2018Traces/machine_usage.tar.gz`
(HTTP 200, `Content-Length: 1774523160`, `Last-Modified: Wed, 15 Feb 2023 04:36:42 GMT`,
Aliyun OSS). Published SHA-256 of the full tar.gz per `trace_2018.md`:
`3e6ee87fd204bb85b9e234c5c75a5096580fdabc8f085b224033080090753a7a` (NOT verified here —
only a prefix was streamed). Schema: `cluster-trace-v2018/schema.txt`.

**Licence / terms as stated by publisher.** The repository contains **no LICENSE file**
and neither `README.md` nor `trace_2018.md` names a licence. `trace_2018.md` says:
"The dowload link will be available after a very short survey (survey link) ... we will
keep the information in the form confidential." The direct OSS URL is nevertheless
committed in the repo's `fetchData.sh` and is publicly readable; **the survey was not
completed for this fetch.** Treat as "publicly released research data, terms unspecified";
cite the repo (and the IWQoS'19 paper *Who Limits the Resource Efficiency of My
Datacenter*, listed there) when publishing results.

**Exact commands.**
```sh
curl -sL --max-time 120 http://aliopentrace.oss-cn-beijing.aliyuncs.com/v2018Traces/machine_usage.tar.gz \
  | tar -xzO 2>/dev/null | head -n 200000 > ali_head.csv      # 7,372,588 bytes, 30 machines m_1932..m_1961
```
```python
# keep 20 machines that are complete in the head and a single 24 h window (day index 1 = 2nd day)
keep = {f"m_{i}" for i in range(1933, 1953)}
rows = [r for r in csv.reader(open("ali_head.csv")) if r[0] in keep and 86400 <= int(r[1]) < 172800]
# written with header row prepended (the raw file has none)
```
**Sampling rule.** `machine_usage.csv` is grouped by machine and time-sorted within each
machine, so the first 200k lines cover only 30 consecutive machine ids (m_1932–m_1961).
m_1932 starts late (first sample at 386,640 s) and m_1961 was truncated by `head`, so the
20 machines are the *first 20 complete ones*: **m_1933 … m_1952** (contiguous ids — not a
random draw over the ~4,000 machines). Time window: `86400 <= time_stamp < 172800`, the
second full day of the 8-day trace (chosen to avoid the trace start). All rows for those
machines in that window are kept; nothing is re-sampled.

**Columns** (from `schema.txt`; the raw CSV has no header, one was added):

| column | type | meaning |
|---|---|---|
| `machine_id` | string | uid of machine |
| `time_stamp` | double | seconds since the (anonymised) start of the trace; start = 0 |
| `cpu_util_percent` | bigint | CPU utilisation, **[0, 100]** |
| `mem_util_percent` | bigint | memory utilisation, **[0, 100]** |
| `mem_gps` | double | normalised memory bandwidth, [0, 100] |
| `mkpi` | bigint | cache misses per thousand instructions |
| `net_in` | double | normalised incoming network traffic, [0, 100] |
| `net_out` | double | normalised outgoing network traffic, [0, 100] |
| `disk_io_percent` | double | disk I/O utilisation [0, 100]; **abnormal values are -1 or 101** |

`trace_2018.md`: "we normalize some values such as memory size and disk size and rescale
such field between [0, 100]. However, there are some invalid values and they are set to
either -1 or 101."

**Observed in the sample.** 10,813 rows, ~540 per machine per day; sampling interval is
irregular (mostly 10–100 s, gaps up to several minutes). `cpu_util_percent` 3–92,
`mem_util_percent` 63–98, `net_in` 16.37–45.04, `net_out` 11.75–38.74,
`disk_io_percent` 0–**101** (101 = invalid sentinel, present in the sample).
**`mem_gps` and `mkpi` are empty in every row** — in the 200k-line head they are 100 %
blank for days 0–5 and only start to be populated late on day 6.

---

## 2. Azure Public Dataset V2 (2019 VM trace) — `azure2019_vm_cpu_sample.csv`

**Source.** <https://github.com/Azure/AzurePublicDataset>, dataset description
`AzurePublicDatasetV2.md`, link list `AzurePublicDatasetLinksV2.txt`, field list
`schema.csv` (release asset). File used:
`https://github.com/Azure/AzurePublicDataset/releases/download/dataset-v2/trace_data_vm_cpu_readings_vm_cpu_readings-file-1-of-195.csv.gz`
(redirects to `release-assets.githubusercontent.com`; `Content-Length: 856259637`).
Note: the older `azurecloudpublicdataset2.blob.core.windows.net/...` URL now returns
HTTP 403; the data are served from GitHub Releases.

**Licence / terms as stated by publisher.** Repository `LICENSE` is
**Creative Commons Attribution 4.0 International (CC BY 4.0)**. `README.md`: "If you do
use either of these VM traces in your research, please make sure to cite our SOSP'17 paper
*Resource Central: Understanding and Predicting Workloads for Improved Resource Management
in Large Cloud Platforms*."

**Exact commands.**
```sh
URL='https://github.com/Azure/AzurePublicDataset/releases/download/dataset-v2/trace_data_vm_cpu_readings_vm_cpu_readings-file-1-of-195.csv.gz'
curl -sL --max-time 540 -r 0-200000000 "$URL" | gunzip -c 2>/dev/null > az_range200.csv
# -> 2,337,165 lines: timestamps 0,300,...,2700 complete (~227k rows each), 3000 partial
```
```python
rows = [r for r in csv.reader(open("az_range200.csv")) if len(r) == 5 and int(r[0]) <= 2700]
present = {vm: {ts} ...}                       # timestamps seen per vm
full = sorted(vm for vm in present if len(present[vm]) == 10)   # 224,344 of 231,445 VMs
pick = set(random.Random(0).sample(full, 20))
# rows for pick, sorted by (timestamp, vmid), header prepended
```
**Sampling rule.** The file is **time-major** (every live VM at timestamp 0, then every
VM at 300, ...), so a 200k-line head is a single 5-minute cross-section. A 200 MB byte
range of the gzip yields 10 complete slices (0–2,700 s). VMs present in all 10 slices were
sorted by id and 20 drawn with `random.Random(0).sample`. Every reading for those 20 VMs
in those 10 slices is kept (20 × 10 = 200 rows). A full simulated day would need ~5.5 GB
(≈19 MB gzip per 5-minute slice), which was out of budget.

**Columns** (from `schema.csv` and `AzurePublicDatasetV2.md`; raw CSV has no header):

| column | type | meaning |
|---|---|---|
| `timestamp` | INTEGER | seconds since trace start, every 5 minutes (300 s) |
| `vmid` | STRING_HASH | encrypted VM id (joins to `vmtable.csv.gz` column 1) |
| `mincpu` | DOUBLE | min CPU utilisation during the 5 minutes |
| `maxcpu` | DOUBLE | max CPU utilisation during the 5 minutes |
| `avgcpu` | DOUBLE | avg CPU utilisation during the 5 minutes |

**Observed in the sample.** 200 rows; `mincpu` 0.334–96.69, `maxcpu` 0.872–97.89,
`avgcpu` 0.685–96.91 — i.e. the utilisation scale is **0–100 (percent of the VM's
cores)**, with full double precision (17 significant digits).

---

## 3. Google cluster-data 2011 (clusterdata-2011-2) — `google2011_task_usage_sample.csv`

**Source.** <https://github.com/google/cluster-data> (`ClusterData2011_2.md`).
Data object: `https://storage.googleapis.com/clusterdata-2011-2/task_usage/part-00000-of-00500.csv.gz`
(91,723,415 bytes — larger than the ~40 MB expected; the whole part file was downloaded).
Field list: `https://storage.googleapis.com/clusterdata-2011-2/schema.csv`. The full
format description is the Google Doc *"Google cluster-usage traces: format + schema"
(2011.11, v2.1)* linked from `ClusterData2011_2.md`.

**Licence / terms as stated by publisher.** `README.md` and `ClusterData2011_2.md`:
"The data and trace documentation are made available under the
**CC-BY** license (<https://creativecommons.org/licenses/by/4.0/>). By downloading it or
using them, you agree to the terms of this license."

**Exact commands.**
```sh
curl -sL --max-time 110 -o google_part0.csv.gz \
  https://storage.googleapis.com/clusterdata-2011-2/task_usage/part-00000-of-00500.csv.gz
gunzip -c google_part0.csv.gz | wc -l        # 2,520,773 rows, 12,478 distinct machine IDs, 600 s .. 5700 s
```
```python
machines = sorted({r[4] for r in csv.reader(gzip.open("google_part0.csv.gz", "rt"))}, key=int)
pick = set(random.Random(0).sample(machines, 20))
# every row whose machine ID is in pick, original order, header prepended
```
**Sampling rule.** part-00000 is time-ordered and covers the first ~85 minutes of the
29-day trace (`start_time` 600 s → `end_time` 5,700 s). 20 machine IDs were drawn with
`random.Random(0).sample` from the sorted list of all 12,478 machine IDs in the part; all
of their task-usage rows are kept. Rows are **per task per 300 s measurement window**,
not per machine: machine utilisation = sum of `cpu_rate` over rows sharing
(`machine_id`, `start_time`).

**Columns** (`schema.csv`, task_usage table, in order; snake_case header added):

| column | type | meaning (per format doc v2.1) |
|---|---|---|
| `start_time`, `end_time` | INTEGER | measurement window, **microseconds** since trace start (+600 s offset); windows are 300 s |
| `job_id`, `task_index` | INTEGER | task identity |
| `machine_id` | INTEGER | machine the task ran on |
| `cpu_rate` | FLOAT | mean CPU usage (core-seconds/second), normalised to the largest machine's capacity |
| `canonical_memory_usage` | FLOAT | mean memory usage, normalised |
| `assigned_memory_usage` | FLOAT | memory assigned, normalised |
| `unmapped_page_cache` | FLOAT | unmapped page-cache memory, normalised |
| `total_page_cache` | FLOAT | total page-cache memory, normalised |
| `maximum_memory_usage` | FLOAT | max memory usage in the window, normalised |
| `disk_io_time` | FLOAT | mean disk I/O time, normalised |
| `local_disk_space_usage` | FLOAT | mean local disk space, normalised |
| `maximum_cpu_rate` | FLOAT | max CPU rate over 1-s samples in the window |
| `maximum_disk_io_time` | FLOAT | max disk I/O time |
| `cycles_per_instruction` | FLOAT | CPI |
| `memory_accesses_per_instruction` | FLOAT | MAI |
| `sample_portion` | FLOAT | fraction of the window for which samples exist |
| `aggregation_type` | BOOLEAN | 1 if the row aggregates several measurements |
| `sampled_cpu_usage` | FLOAT | CPU usage from a random 1-s sample in the window |

**Observed in the sample.** 3,829 rows over 20 machines (~190 per machine, ~13 concurrent
tasks per machine per window). All resource columns are **0–1 normalised** (not
percent): `cpu_rate` 0–0.2515, `canonical_memory_usage` 0–0.2258,
`maximum_memory_usage` 0–0.2268, `disk_io_time` 0–0.2292, `sampled_cpu_usage` 0–0.4751,
`maximum_cpu_rate` 0–**2.102** (peaks may exceed 1 relative to the normalisation base).

---

## Cross-source cautions for the simulator

* Utilisation scales differ: Alibaba integer **0–100**, Azure double **0–100**,
  Google double **0–1** (normalised to the largest machine). Normalise before mixing.
* Time units differ: Alibaba and Azure seconds; Google **microseconds**.
* Granularity differs: Alibaba per machine (irregular 10 s–minutes), Azure per VM
  (5 min), Google per task (5 min windows) — aggregate Google to machines first.
* Only the Alibaba sample spans a full day; Azure covers 50 min and Google ~85 min.
* Invalid-value sentinels: Alibaba `disk_io_percent` 101 (and -1 elsewhere).
* `alibaba2018_normalised.csv` in this directory was **not** produced by this fetch (it
  appeared during the session, apparently derived from the Alibaba sample by another
  process) and is not covered by this provenance note.

## Derived files (generated in-repo, not downloaded)
- `alibaba2018_normalised.csv`: produced by `water.traces.normalise_alibaba2018()` from
  `alibaba2018_machine_usage_sample.csv`; columns machine_id,t_s,cpu_util,mem_util with utilisation
  scaled from percent to 0..1; rows with blank utilisation dropped. Regenerate with
  `python -c "from water.traces import normalise_alibaba2018 as f; f('fixtures/alibaba2018_machine_usage_sample.csv','fixtures/alibaba2018_normalised.csv')"`.
- `azure2019_normalised.csv`: produced by `water.traces.normalise_azure2019()` from
  `azure2019_vm_cpu_sample.csv`. The Azure trace has no memory column, so `mem_util` is set equal to
  `cpu_util` as a stand-in; treat memory results on this fixture as illustrative only.
- `google2011_task_usage_sample.csv` is per-task rows and is NOT yet normalised (needs aggregation by
  machine and window); kept for later.
