# Massive processed data cleanup · December 26, 2026

The live store now contains only four Massive pipelines, all using snapshot
`9be574eb8603` and permanent security IDs. **All raw files were kept.**
The [verification summary](summary.json) records the full IDs and checksums.

| Output | Source in Process Data | Pipeline | Histories | Bars |
|---|---|---|---:|---:|
| 15m | 15m | `ab3255419d51` | 8,084 | 154,541,741 |
| 1h | 15m | `551c7af7f4bf` | 8,084 | 39,193,515 |
| 4h | 15m | `71eb686bae5a` | 8,084 | 12,275,979 |
| 1d | 1d | `2e801677a152` | 8,087 | 6,464,312 |

## What changed

The [live operation](live-operation.json) removed 115,130 Parquet files
from [12 superseded pipelines](live-preview.json), including 57,757 inactive
revisions. A [second operation](trial-operation.json) removed 32,351 superseded
files from the earlier staging build. Together the files contained 20,573,622,923
bytes. Both deletion journals matched their previews and have no pending work.

Earlier corporate action records, including `9179bec7f445` and `d708fcbe2e34`,
remain available for reference. Their processed files are gone, so those
snapshots no longer appear in Process Data. Saved runs were left in place.
Replaying a run that depends on a deleted pipeline would require rebuilding
its inputs. The [original verification](../security_history_verified_2026-12-26/README.md)
describes the store before this cleanup.

## Checks after deletion

- The [live baseline](live-before.json) and [final inventory](live-after.json)
  matched for all 56,466 raw files, including 50,974 from Massive, and all
  98 processed files from other providers. These checks cover active and
  historical versions, file hashes and catalog metadata. The [staging baseline](trial-before.json)
  and [final staging inventory](trial-after.json) matched for all 33,620 raw files.
- The [live disk scan](live-after-paths.json) and [staging disk scan](trial-after-paths.json)
  found no missing or untracked Parquet files. All 32,339 retained live
  outputs matched the [original file indexes](../security_history_verified_2026-12-26/live/verification/).
- [Price checks](after/price-validation.json) covered all 212,475,547 bars
  across the four intervals. [Pipeline verification](after/verification/summary.json)
  found zero failed or invalid histories.
- The [Process Data test](dashboard.json) found exactly the four choices above.
  The [backtest](position-live.json) reproduced the original positions across
  the AACI to XRPN change on all four timeframes. The three securities that
  used AACI still held separate positions.
