# fzkcode core concept

## 目的

fzkcode core は、LLM コーディングエージェントの状態遷移を安全に表現するための最小核である。

対象には、通常の対話、モデル呼び出し、ツール実行、ユーザーへの質問、承認待ち、タイマー、サブエージェント、並列実行、長時間タスク、レビュー、計画、文脈圧縮、fork、undo、handoff を含む。

目的は、壊れにくい実装を作ることではない。**間違った状態更新が書けない基盤**を作ることである。

core は、状態更新を少数の線形資源の所有権遷移として表す。正しい権限、正しい状態、正しい未消費 capability を持たないコードは、Event を生成できない。外部入力が不正であっても、検証済み Command に変換できなければ状態遷移へ到達しない。

優先順位は次の通り。

```text
堅さ > 小ささ >= 柔軟さ
```

core は具体的なエージェント機能を列挙しない。モデル、ツール、MCP、LSP、UI、権限ルール、プロンプト、チーム機能、要約生成などは core の外に置く。core が持つのは、それらを壊れない形で表現する protocol だけである。

---

## 全体像

core の外形は、3つの名詞と2つの純関数で構成される。

```text
Event
Cell
Message

decide
fold
```

protocol の中心資源は1つだけである。

```text
Claim
```

`Turn`、`Port`、`Slot`、`Obligation`、`Timer`、`ToolCall`、`Approval`、`SubagentTask`、`Handoff` は core primitive ではない。すべて Claim の使い方として表す。

core の Event は最小で次の4種類。

```text
Genesis
ClaimOpened
ClaimSettled
DomainFact
```

この4種類以外の Event variant を core に増やさない。

---

## Event

Event は確定した事実である。

性質:

```text
不変
append-only
Cell 内で全順序
状態の唯一の源泉
```

Event は外部から作れない。`Event` と追記単位である `DecidedBatch` の constructor は非公開にする。store が受け付ける追記入力は `DecidedBatch` のみである。

```text
外部入力
  -> WireCommand
  -> 検証
  -> CheckedCommand
  -> decide
  -> DecidedBatch
  -> append
```

この経路を通らない Event 生成は、コンパイル不能にする。

---

## Cell

Cell は、単一書き込み対象の Event stream である。

```text
Cell = CellId + Event log
```

Cell は mutable な状態を直接保持しない。状態は常に Event log の fold で得る。

```text
state = fold(events)
```

Cell は他 Cell の log を読まない。複数 Cell の縫合、lineage の解決、snapshot の読み込み、cross-cell routing は shell の責務である。

Cell は root Claim を持つ。root Claim が open なら Cell は Live、settled なら Cell は Sealed である。

```text
CellState =
  Live   { root: OpenClaim, open_claims: ClaimMap }
| Sealed { reason: SealReason, successor: Option<CellId> }
```

Sealed Cell に通常の Claim を追加する `Tx<Live>` は作れない。handoff、cancel、failure 後の旧 Cell 追記は型で到達不能にする。

---

## Message

Message は Cell 境界または外界境界を越える封筒である。

Message には2方向がある。

```text
Command = inbound Message
Intent  = outbound Message
```

Command は状態変更の入力である。Intent は外界または他 Cell への依頼である。Intent の結果は、相関した Command として戻る。

Message は最低限次を持つ。

```text
message_id
cell_id
claim_id または stable_claim_id
idempotency_key
payload_ref
responder_claim
observed_revision
```

外部から届く Message は信用しない。Message はまず検証され、`CheckedCommand` に変換できた場合だけ `decide` に入る。

---

## decide

`decide` は状態変更の唯一の門である。

```text
decide(state, checked_command) -> DecidedBatch | Reject
```

`decide` は Intent を返さない。Event だけを返す。

禁止:

```text
Event と Intent を同時に返す
Event append と副作用送信を同じ関数で行う
外部 IO を行う
clock / random / async に依存する
```

`decide` は純粋である。同じ state と同じ checked command からは同じ DecidedBatch または同じ Reject を返す。

---

## fold

`fold` は Event log から任意の射影を作る純関数である。

```text
fold(events) -> X
```

以下はすべて fold の実例であり、独立した primitive ではない。

```text
state
open claim map
current head routing
conversation view
todo view
mailbox view
outbox view
usage view
handoff lineage view
```

`derive_effects` も fold の一種である。

```text
derive_effects(committed_events) -> Intent[]
```

Intent は commit 済み Event からだけ導出される。outbox は canonical source ではなく、`derive_effects` の materialized projection である。

---

## Claim

Claim は core protocol の中心資源である。

```text
Claim = Cell log 上に存在する線形資源
```

Claim は一度 open され、一度だけ settle される。settle できる主体は Claim の authority で決まる。

Claim は次のものをすべて表す。

```text
作業単位        turn, planning step, review, background task
埋めるべき穴    assistant.final, plan.final, patch.diff, summary.seed
外部応答待ち    LLM call, tool call, approval, question, timer, child cell
所有権移動      handoff, compaction, long-running task transfer
```

Claim は「何の機能か」ではなく、「誰が、何を、一度だけ確定できるか」を表す。

---

## Claim identity

Claim の identity は二層である。

```text
StableClaimId   = handoff を跨いで安定する論理 identity
PhysicalClaimId = 特定 Cell 内の物理 instance
```

通常の結果は PhysicalClaimId 宛に戻る。handoff 後に古い PhysicalClaimId へ結果が届いた場合、fold で得た current head projection により新しい PhysicalClaimId へ redirect するか、すでに moved 済みとして reject する。

```text
stable_id -> current PhysicalClaimId
```

この projection は canonical state ではない。Event log から導出される読み取りモデルである。

---

## ClaimOpened

`ClaimOpened` は Claim を開始する Event である。

概念的な形:

```text
ClaimOpened {
  physical_id: PhysicalClaimId,
  stable_id: StableClaimId,
  parent: Option<PhysicalClaimId>,
  key: ClaimKey,
  authority: Authority,
  emission: Emission,
  join: JoinMode,
  exclusivity: Exclusivity,
  request_ref: Option<TypedArtifactRef>,
  response_schema: Option<SchemaRef>,
  idempotency_key: Option<IdempotencyKey>
}
```

重要な制約:

```text
同じ physical_id は二度 open できない
Sealed Cell では open できない
exclusivity に違反する open はできない
parent が存在する場合、parent は open でなければならない
```

`ClaimOpened` を作るには、core が発行した open capability が必要である。

---

## ClaimSettled

`ClaimSettled` は Claim を終端化する Event である。

概念的な形:

```text
ClaimSettled {
  physical_id: PhysicalClaimId,
  by: AuthorityProof,
  outcome: Outcome,
  result_ref: Option<TypedArtifactRef>
}
```

重要な制約:

```text
open Claim だけが settle できる
settle は一度だけ
settle 後の Claim は再 open も再 settle もできない
許可された authority の proof がなければ settle できない
parent を settle するには join 条件が満たされていなければならない
```

Claim の二重 settle は `OpenClaimCap` の消費でコンパイル不能にする。永続ログ破損や外部改竄で二重 settle が現れた場合は、`fold_checked` で検出する。

---

## Authority

Authority は Claim を settle できる主体である。

```text
Authority =
  Kernel
| Responder(AllowedResponder)
```

```text
AllowedResponder =
  Executor(ExecutorId)
| Cell(CellId)
| User
| Timer
```

Responder が作れる outcome と Kernel が作れる outcome は型で分ける。

```text
ResponderOutcome =
  Fulfilled
| Failed

KernelOutcome =
  Cancelled
| TimedOut
| Moved { to_cell: CellId, to_claim: PhysicalClaimId }
| Sealed { reason: SealReason, successor: Option<CellId> }
```

Responder は `Moved`、`TimedOut`、`Cancelled`、`Sealed` を作れない。Kernel outcome を作るには Kernel capability が必要である。

---

## Emission

Emission は Claim open 時に外向き Intent を発生させるかを表す。

```text
Emission =
  None
| IssueIntent { destination, request_ref, idempotency_key }
| AdoptExisting { original_intent_id, previous_physical_claim }
```

意味:

```text
None
  local Claim。Intent を出さない。

IssueIntent
  新しい外部要求または cross-cell 要求を出す。
  derive_effects はこの committed ClaimOpened から Intent を作る。

AdoptExisting
  既に外部へ出ている要求を新しい Cell / Claim 側で待ち受ける。
  derive_effects は Intent を作らない。
```

`IssueIntent` と `AdoptExisting` は型で分ける。adopted Claim から外部要求を再送する経路は存在しない。

---

## JoinMode

JoinMode は parent Claim が child Claim をどう待つかを表す。

```text
JoinMode =
  Detached
| Required
| Race { group: JoinGroupId }
| Quorum { group: JoinGroupId, n: NonZeroUsize }
| DeadlineFor { target: PhysicalClaimId }
```

parent Claim を settle するには、fold が発行する `GateSatisfiedCap` が必要である。

`GateSatisfiedCap` は、JoinMode の条件を満たした場合だけ作れる。

例:

```text
Required child がすべて settled
Race group のいずれかが settled
Quorum group が n 件 settled
Deadline timer が settled
```

未完了の required Claim を無視して parent を進めることはできない。

---

## Exclusivity

Exclusivity は Claim の多重化制約である。

```text
Exclusivity =
  None
| OpenExclusive(ExclusionKey)
| EverExclusive(ExclusionKey)
```

意味:

```text
OpenExclusive
  同じ scope 内で同じ key の open Claim は同時に1つだけ。

EverExclusive
  同じ scope 内で同じ key の Claim は履歴上1つだけ。
```

表現例:

```text
同一 Cell の active step は同時に1つ
同一 step の provider stream は同時に1つ
assistant.final は同一 parent に対して1つだけ
同一 task owner は同時に1つ
```

この制約は Claim open capability の発行時に検査される。違反する ClaimOpened は作れない。

---

## DomainFact

DomainFact は domain-specific な事実である。

概念的な形:

```text
DomainFact {
  domain: DomainId,
  kind: FactKind,
  attached_to: Option<PhysicalClaimId>,
  payload_ref: TypedArtifactRef
}
```

DomainFact は protocol state を変えない。

禁止:

```text
Claim を open する
Claim を settle する
Cell を seal する
Intent を発生させる
AuthorityProof を作る
GateSatisfiedCap を作る
```

DomainFact は次のような情報を載せるために使う。

```text
transcript part
streaming text delta
reasoning delta
tool input delta
patch metadata
usage / cost
todo update
mailbox message
review note
permission prompt text
summary metadata
UI marker
```

DomainFact により、core Event variant を増やさずに機能を拡張できる。

---

## Genesis

Genesis は Cell の出自を表す最初の Event である。

```text
Genesis =
  Root
| Lineage {
    parent_cell: CellId,
    cutoff_seq: Seq,
    parent_digest: Digest,
    fold_version: FoldVersion
  }
| Snapshot {
    predecessor_cell: CellId,
    cutoff_seq: Seq,
    predecessor_digest: Digest,
    seed_ref: TypedArtifactRef,
    fold_version: FoldVersion
  }
```

意味:

```text
Root
  新規 Cell。

Lineage
  fork / undo。親 Cell の cutoff までを前提にした新 Cell。

Snapshot
  handoff / compaction。旧 Cell の cutoff までを要約 seed に変換した新 Cell。
```

Genesis は root Claim を開始する。Genesis のない Cell は無効である。Genesis が複数ある Cell も無効である。

---

## Handoff

Handoff は Cell の所有権と文脈を新 Cell へ移す操作である。compaction は Handoff の一種である。

Handoff は mid-task を含む。未完了 Claim が残っている状態でも実行できる。

Handoff は atomic batch として表す。

```text
old cell:
  open Claim を ClaimSettled(Moved) で閉じる
  root Claim を ClaimSettled(Sealed { reason: Handoff, successor }) で閉じる

new cell:
  Genesis(Snapshot) を置く
  moved された Claim を ClaimOpened(AdoptExisting) として採用する
```

制約:

```text
old physical Claim は Moved 後に再 settle できない
new physical Claim は同じ StableClaimId を引き継ぐ
AdoptExisting は Intent を再発生させない
old Cell は Sealed になり、通常追記を受け付けない
stable_id -> current physical head は fold で導出される
```

外部 executor、user、child Cell から古い physical Claim 宛に結果が返ってきても、old Claim は moved 済みである。shell は current head projection に従って新 Claim へ配送するか、古い結果として reject する。

---

## Fork と undo

Fork は `Genesis(Lineage)` を持つ新 Cell である。

Undo は過去の prefix を fold した読み取り操作である。既存 log を巻き戻して書き換えない。

```text
undo view = fold(parent_events[..cutoff])
fork = new Cell with Genesis(Lineage { parent, cutoff, digest })
```

既存 Event の削除、上書き、再採番は禁止である。

---

## Intent delivery

Intent は committed `ClaimOpened` からだけ導出される。

```text
ClaimOpened(Emission::IssueIntent) -> Intent
ClaimOpened(Emission::None) -> no Intent
ClaimOpened(Emission::AdoptExisting) -> no Intent
DomainFact -> no Intent
ClaimSettled -> usually no Intent, except declared kernel cascade projection
```

Intent delivery は at-least-once である。各 Intent は idempotency key を持つ。

core が保証するもの:

```text
同じ log から同じ Intent が導出される
同じ idempotency key の論理作用は一度として扱われる
terminal 済み Claim への result は状態を進めない
```

core が保証しないもの:

```text
外部 API の物理的 exactly-once
外部プロセスの確実な停止
ネットワーク配送の一度きり性
```

外部副作用の exactly-once は不可能である。core は at-least-once + idempotency key + terminal-once を提供する。

---

## 型と所有権

core は状態更新を capability の消費として実装する。

代表的な型:

```text
Tx<Live>
Tx<Sealed>
OpenClaimCap
SettledClaimCap
AuthorityProof
ResponderProof<R>
KernelCap
TransferCap
GateSatisfiedCap
OpenPermit
```

規則:

```text
Event constructor は非公開
DecidedBatch constructor は非公開
ClaimCap は Clone / Copy 不可
OpenClaimCap は settle で消費される
Tx<Live> がなければ ClaimOpened は作れない
AuthorityProof がなければ ClaimSettled は作れない
TransferCap がなければ Moved は作れない
GateSatisfiedCap がなければ parent Claim は settle できない
OpenPermit がなければ exclusivity 付き Claim は open できない
```

これにより、次の更新は public API から書けない。

```text
Event の手作り append
Claim の二重 settle
wrong responder による settle
responder による Moved 偽装
未完了 child を無視した parent settle
Sealed Cell への通常追記
handoff 後の旧 Claim 再開
AdoptExisting からの外部要求再送
assistant.final の二重確定
同一 Cell の active step 二重化
```

外部 wire 入力については、コンパイル不能ではなく runtime reject になる。reject された入力は Event を生成しない。

永続ログ破損については、`fold_checked`、canonical codec、digest、schema version、fold version により検出する。

---

## 不変条件

core が守る不変条件は5つである。

### L — Log

各 Cell の log は単一書き込み、append-only、全順序、不変である。状態は log の fold からだけ得る。

### W — Write boundary

Event は `decide` が返す `DecidedBatch` からしか append できない。外部 code は Event を鋳造できない。

### D — Determinism

状態、projection、effect derivation はすべて Event log 上の決定的な fold である。同じ log から同じ結果を得る。

### I — Idempotency

Message delivery は at-least-once でよい。ただし Intent と result は idempotency key と Claim terminal によって論理的に重複適用されない。

### C — Claim closure

各 Claim は一度だけ settle される。settle できるのは Claim が指定した authority だけである。terminal は最終である。

---

## 表現対応

coding agent の主要動作は次のように表す。

```text
session
  Cell

turn
  OpenExclusive な step Claim

assistant final output
  EverExclusive な local Claim + artifact

LLM call
  ClaimOpened(authority=Executor(model), emission=IssueIntent)

tool call
  ClaimOpened(authority=Executor(tool), emission=IssueIntent)

user question / approval
  ClaimOpened(authority=User, emission=IssueIntent)

timer
  ClaimOpened(authority=Timer, emission=IssueIntent)

subagent
  child Cell + ClaimOpened(authority=Cell(child), emission=IssueIntent)

parallel tools
  複数の Required child Claims

background task
  Detached child Claim

review quorum
  Quorum group の child Claims

race
  Race group の child Claims

compaction
  Snapshot Genesis + Claim Moved/AdoptExisting

handoff
  old Cell Sealed + new Cell Snapshot + open Claim adoption

fork
  Genesis(Lineage)

undo
  prefix fold

transcript streaming
  DomainFact

patch / diff
  DomainFact または artifact attached to Claim

todo / mailbox
  DomainFact projection または専用 Cell kind
```

---

## core に含めるもの

```text
Event / Cell / Message
Claim protocol
Genesis / ClaimOpened / ClaimSettled / DomainFact
decide / fold / derive_effects
canonical codec / digest / version
DecidedBatch / W boundary
PhysicalClaimId / StableClaimId / ClaimKey
Authority / AuthorityProof / Outcome
Emission / JoinMode / Exclusivity
TypedArtifactRef / SchemaRef / ArtifactRef
mid-task handoff as move/adopt
stable_id -> current physical head projection
capability API
fold_checked
```

---

## core の外に置くもの

```text
LLM provider
model catalog / pricing / fallback
tool executor
MCP / LSP / browser
shell command execution
permission rule evaluation
approval UI
agent prompts / roles / skills
hooks
team runtime policy
mailbox semantics
todo semantics
transcript rendering
stream delta rendering
patch display
compaction summary generation
overflow threshold
SQLite / WAL / outbox runner
TUI / CLI / HTTP / SDK
installer / telemetry / share
```

core 外の部品は、Event を直接書けない。外側の部品ができることは、Command を提出すること、Intent を実行して結果 Command を返すこと、projection を読むことだけである。

---

## Shell

Shell は core ではない。Shell は IO と組み立てを担当する。

責務:

```text
Event log persistence
single writer transaction
inbox / outbox materialization
artifact storage
lineage-aware loading
cross-cell routing
current head routing table
crash recovery
retry scheduling
timer delivery
multi-cell handoff commit
```

Shell は source of truth ではない。source of truth は Event log である。

multi-cell handoff commit は shell の実装責務である。ただし、commit される protocol は core の `Moved` / `AdoptExisting` / `Sealed` で定義される。

---

## Artifact

大きい content は core Event に入れない。

```text
prompt body
model raw response
tool input/output
file diff
transcript delta
reasoning text
summary
image / pdf / binary
```

これらは content-addressed artifact として保存し、Event は参照だけを持つ。

```text
TypedArtifactRef {
  schema_ref,
  schema_digest,
  artifact_ref,
  content_digest,
  codec_version
}
```

core は artifact の中身を decode しない。schema、digest、参照の整合性だけを扱う。

---

## Versioning

永続化される canonical 構造は version と digest を持つ。

```text
event_schema_version
fold_version
schema_digest
content_digest
```

未知 version は reject する。暗黙の upcast はしない。

codec は決定的でなければならない。

```text
固定フィールド順
長さ前置
明示タグ
map の非決定順禁止
float 禁止または canonical 化
serde_json::Value を protocol state に入れない
```

---

## 保証範囲

core 内で構造的に保証するもの:

```text
Event 偽造不可
Sealed Cell 追記不可
Claim 二重 settle 不可
wrong responder settle 不可
responder による kernel outcome 偽装不可
unmet join の parent settle 不可
active Claim の排他制約
assistant final の一度きり確定
handoff 後の旧 Claim 再開不可
AdoptExisting からの Intent 再発行不可
Intent/Event dual-write 不可
```

runtime reject で保証するもの:

```text
外部 wire command の不正 responder
存在しない ClaimId
stale revision
stale physical ClaimId
schema 不一致
idempotency 重複
```

検出で保証するもの:

```text
DB 直接改竄
canonical bytes 破損
digest 不一致
未知 schema version
fold version 不一致
```

保証しないもの:

```text
外部副作用の exactly-once
外部 process の確実な cancel
外部 responder identity の認証そのもの
UI projection reader の実装正当性
executor の idempotency 契約違反
```

---

## Trusted core

trusted part は小さく保つ。

```text
canonical decoder / encoder
fold_checked
capability 発行ロジック
decide dispatcher
claim transition builders
derive_effects
store.append の DecidedBatch 境界
```

trusted part の外側は、Event を作れない。外側の失敗は Command reject、Intent retry、DomainFact の誤表示、または executor failure に閉じ込める。

---

## 最終形

fzkcode core は次の形で定義される。

```text
Core =
  Event / Cell / Message
  decide / fold
  Claim protocol

ProtocolEvent =
  Genesis
| ClaimOpened
| ClaimSettled
| DomainFact
```

Claim は一度だけ open され、一度だけ settle される。settle できる主体は authority で決まる。外部要求は `IssueIntent` Claim からだけ生まれる。handoff は `Moved` と `AdoptExisting` の組み合わせで表す。domain-specific な情報は `DomainFact` と artifact に逃がし、protocol state を変えさせない。

この形により、fzkcode core は特定のコーディングエージェント機能セットではなく、任意のコーディングエージェント動作を、型と所有権で壊れない Claim 遷移として表す最小核になる。
