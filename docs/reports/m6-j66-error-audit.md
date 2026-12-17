# J66.1 Milvus TSO / ID 错误消费审计

- 固定源码：`milvus-io/milvus` `v3.0.1` / `658cbd16899bb715a17d4d6f727531a376678ca6`。
- 审计状态：`not_run`。
- J00 基线摘要：`2c6452f9d1ef2739b53129d7d08113635957b0850a073aa904b0eb10742f0ae1`。
- `internal/allocator/` 在 J00 文件摘要表中没有条目；审计器会显示摘要覆盖缺口，不将该扫描当作已认证结果。
- DEC-M6-1 尚未批准；本报告不宣称 R08 已关闭。

| 审计点 | 源文件 | 扫描状态 | distinguishes_key_not_found_from_io_error | swallows_backend_error | risk_level | proposed_disposition |
|---|---|---|---:|---:|---|---|
| TSO loadTimestamp / InitTimestamp | `internal/tso/tso.go` | not_run | false | false | unassessed | Unassessed until source scan. Planned disposition: Propagate every persisted-window load error except merr.ErrIoKeyNotFound. |
| TSO timestamp utility | `internal/util/tsoutil/tso.go` | not_run | false | false | unassessed | Unassessed until source scan. Planned disposition: Keep utility conversion errors explicit; investigate any backend error suppression. |
| Global ID allocator initial Load / Save | `internal/allocator/` | not_run | false | false | unassessed | Unassessed until source scan. Planned disposition: Propagate backend Load / Save errors; only explicit key-not-found may initialize empty state. |
| M/session/id initialization and CAS | `internal/util/sessionutil/session_util.go` | not_run | false | false | unassessed | Unassessed until source scan. Planned disposition: Propagate session read and CAS errors; do not treat backend failures as absent state. |
| DataCoord catalog GcConfirm first-read / empty-state handling | `internal/metastore/kv/datacoord/kv_catalog.go` | not_run | false | false | unassessed | Unassessed until source scan. Planned disposition: Distinguish a missing GcConfirm record from backend read failures. |
| etcd config source initial read and polling failures | `pkg/config/etcd_source.go` | not_run | false | false | unassessed | Unassessed until source scan. Planned disposition: Surface initial-read and polling failures; never replace failed reads with empty config. |

## 结构化结果

```json
{
  "schema": "m6-j66-tso-error-audit/v1",
  "task": "J66.1",
  "milvus": {
    "repository": "milvus-io/milvus",
    "tag": "v3.0.1",
    "commit": "658cbd16899bb715a17d4d6f727531a376678ca6"
  },
  "baseline": {
    "path": "docs/baselines/j00-source-baseline.json",
    "sha256": "2c6452f9d1ef2739b53129d7d08113635957b0850a073aa904b0eb10742f0ae1"
  },
  "source_audit": {
    "status": "not_run",
    "reason": "Fixed Milvus source checkout was not available in the current worktree or checked local cache paths.",
    "head_commit": null,
    "tag_commit": null,
    "files_checked": [],
    "baseline_digest_gaps": [
      "internal/allocator/ has no file digests in the J00 baseline."
    ]
  },
  "findings": [
    {
      "target_id": "tso_timestamp",
      "source_point": "TSO loadTimestamp / InitTimestamp",
      "source_files": [
        "internal/tso/tso.go"
      ],
      "code_points_found": [],
      "assessment": "not_run",
      "distinguishes_key_not_found_from_io_error": false,
      "swallows_backend_error": false,
      "risk_level": "unassessed",
      "proposed_disposition": "Unassessed until source scan. Planned disposition: Propagate every persisted-window load error except merr.ErrIoKeyNotFound."
    },
    {
      "target_id": "tsoutil",
      "source_point": "TSO timestamp utility",
      "source_files": [
        "internal/util/tsoutil/tso.go"
      ],
      "code_points_found": [],
      "assessment": "not_run",
      "distinguishes_key_not_found_from_io_error": false,
      "swallows_backend_error": false,
      "risk_level": "unassessed",
      "proposed_disposition": "Unassessed until source scan. Planned disposition: Keep utility conversion errors explicit; investigate any backend error suppression."
    },
    {
      "target_id": "global_id_allocator",
      "source_point": "Global ID allocator initial Load / Save",
      "source_files": [
        "internal/allocator/"
      ],
      "code_points_found": [],
      "assessment": "not_run",
      "distinguishes_key_not_found_from_io_error": false,
      "swallows_backend_error": false,
      "risk_level": "unassessed",
      "proposed_disposition": "Unassessed until source scan. Planned disposition: Propagate backend Load / Save errors; only explicit key-not-found may initialize empty state."
    },
    {
      "target_id": "session_registration",
      "source_point": "M/session/id initialization and CAS",
      "source_files": [
        "internal/util/sessionutil/session_util.go"
      ],
      "code_points_found": [],
      "assessment": "not_run",
      "distinguishes_key_not_found_from_io_error": false,
      "swallows_backend_error": false,
      "risk_level": "unassessed",
      "proposed_disposition": "Unassessed until source scan. Planned disposition: Propagate session read and CAS errors; do not treat backend failures as absent state."
    },
    {
      "target_id": "datacoord_gc_confirm",
      "source_point": "DataCoord catalog GcConfirm first-read / empty-state handling",
      "source_files": [
        "internal/metastore/kv/datacoord/kv_catalog.go"
      ],
      "code_points_found": [],
      "assessment": "not_run",
      "distinguishes_key_not_found_from_io_error": false,
      "swallows_backend_error": false,
      "risk_level": "unassessed",
      "proposed_disposition": "Unassessed until source scan. Planned disposition: Distinguish a missing GcConfirm record from backend read failures."
    },
    {
      "target_id": "etcd_config_source",
      "source_point": "etcd config source initial read and polling failures",
      "source_files": [
        "pkg/config/etcd_source.go"
      ],
      "code_points_found": [],
      "assessment": "not_run",
      "distinguishes_key_not_found_from_io_error": false,
      "swallows_backend_error": false,
      "risk_level": "unassessed",
      "proposed_disposition": "Unassessed until source scan. Planned disposition: Surface initial-read and polling failures; never replace failed reads with empty config."
    }
  ],
  "r08_disposition": {
    "decision": "DEC-M6-1",
    "approved": false,
    "r08_closed": false
  }
}
```

源码 checkout 不存在或无法通过固定版本与摘要校验时，结果必须保持 `not_run` / `partial`，不得推断源码结论。
