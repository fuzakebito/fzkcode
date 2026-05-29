# fzkcode architecture

## 目的

fzkcode は、LLM コーディングエージェントの状態遷移を安全に実装するための基盤である。

目的は「注意して実装すれば壊れない」ことではない。**間違った状態更新が書けない**ことを目的にする。Event の偽造、二重終端、誤った応答者による確定、handoff 後の旧状態更新、未完了作業を無視した前進、状態更新と副作用の dual-write を、型・所有権・到達不能性で封じる。

優先順位は次の通り。

```text
堅さ > 小ささ >= 柔軟さ
```

core は特定のエージェント機能セットを列挙しない。core が持つ protocol primitive は **Claim** だけである。turn、tool call、LLM call、approval、question、timer、subagent、review、handoff、compaction、background task は Claim の使い方として表す。

core の外形は次の5つで固定する。

```text
Event
Cell
Message

decide
fold
```

core の protocol Event は次の4種類で固定する。

```text
Genesis
ClaimOpened
ClaimSettled
DomainFact
```

この4種類以外の protocol Event variant を core に増やさない。

---

## 1. クレート構成

### 1.1 `fzkcode-core`

純粋な状態遷移 crate。

必須制約:

```text
#![forbid(unsafe_code)]
IO なし
clock なし
random なし
async なし
thread spawn なし
network なし
filesystem なし
process 実行なし
serde_json::Value を protocol state に入れない
```

責務:

```text
Event / Cell / Message の型定義
Claim protocol
capability / typestate API
WireCommand -> CheckedCommand 検証
CheckedCommand -> DecidedBatch 決定
fold / fold_checked
projection 定義
derive_effects
canonical codec / digest / versioning
```

`fzkcode-core` は artifact bytes を読まない。Event は `TypedArtifactRef` だけを持つ。

### 1.2 `fzkcode-shell`

IO と組み立てを担当する crate。

責務:

```text
SQLite 永続化
単一 writer transaction
inbox / outbox materialization
artifact storage
lineage-aware loading
cross-cell routing
current-head routing table
retry scheduling
timer delivery
crash recovery
multi-cell handoff commit
```

`shell` は source of truth ではない。source of truth は Event log である。shell の table は Event log から導出される projection または配送補助である。

### 1.3 `fzkcode-exec-*`

外部実行 adapter。

例:

```text
LLM provider executor
tool executor
MCP executor
LSP executor
browser executor
shell command executor
timer executor
user responder adapter
```

executor は Event を作れない。Intent を実行し、結果を Command として返すだけである。

### 1.4 `fzkcode-ui-*`

UI / CLI / HTTP / SDK adapter。

UI は projection を読み、user action を Command に変換する。UI は core state を直接変更できない。

---

## 2. core の公開境界

### 2.1 外部に公開する型

外部 crate が扱える主な型:

```rust
pub struct CellId(...);
pub struct CmdId(...);
pub struct StableClaimId(...);
pub struct PhysicalClaimId(...);
pub struct IdempotencyKey(...);
pub struct ArtifactRef(...);
pub struct SchemaRef(...);
pub struct Digest(...);

pub struct Event(...);          // opaque
pub struct DecidedBatch(...);   // opaque
pub struct WireCommand(...);
pub struct CheckedCommand(...); // core 検証後のみ生成可能
pub struct Intent(...);
pub struct Reject(...);
```

`Event` と `DecidedBatch` は opaque である。外部 crate は読み取り accessor だけを使える。

### 2.2 非公開にするもの

以下の constructor は `pub(crate)` 以下にする。

```text
EventInner
EventKind
DecidedBatchInner
ClaimOpened event constructor
ClaimSettled event constructor
Genesis event constructor
DomainFact event constructor
OpenClaimCap constructor
AuthorityProof constructor
GateSatisfiedCap constructor
TransferCap constructor
OpenPermit constructor
```

外部 crate は Event を鋳造できない。append は `&DecidedBatch` だけを受ける。

```rust
impl Store {
    pub fn append(&mut self, batch: &DecidedBatch) -> Result<AppendReceipt, StoreError>;
}
```

raw Event、EventKind、JSON、bytes を append する API は存在しない。

---

## 3. 識別子と参照

### 3.1 Cell

```text
CellId = caller-supplied opaque id
Seq    = per-cell monotonic sequence number
```

core は `CellId` を生成しない。shell が一意性を保証する。

### 3.2 Claim identity

Claim は二層 identity を持つ。

```text
StableClaimId   = handoff を跨ぐ論理 identity
PhysicalClaimId = 特定 Cell 内の物理 instance
```

規則:

```text
同一 Cell 内で同じ PhysicalClaimId は一度だけ open できる
StableClaimId は handoff / adoption で引き継げる
結果 Command は PhysicalClaimId または StableClaimId claim を持てる
routing は stable_id -> current PhysicalClaimId projection で決まる
```

### 3.3 Artifact

大きい content は Event に入れない。

```text
prompt body
model request / response
tool input / output
file diff
transcript delta
reasoning text
summary
image / pdf / binary
```

Event は `TypedArtifactRef` だけを持つ。

```rust
pub struct TypedArtifactRef {
    pub schema_ref: SchemaRef,
    pub schema_digest: Digest,
    pub artifact_ref: ArtifactRef,
    pub content_digest: Digest,
    pub codec_version: u32,
}
```

core は artifact bytes を decode しない。schema/digest/ref の整合性だけを扱う。

---

## 4. Event model

### 4.1 Event envelope

永続化される Event は envelope と kind に分かれる。

```rust
pub struct EventEnvelope {
    pub cell_id: CellId,
    pub seq: Seq,
    pub event_schema_version: u32,
    pub fold_version: u32,
    pub prev_digest: Option<Digest>,
    pub event_digest: Digest,
    kind: EventKind, // private
}
```

`seq` は Cell 内で連続する。`prev_digest` は同一 Cell の直前 Event digest を指す。`event_digest` は canonical encoding の digest である。

### 4.2 EventKind

core protocol Event は4種類だけである。

```rust
pub(crate) enum EventKind {
    Genesis(Genesis),
    ClaimOpened(ClaimOpened),
    ClaimSettled(ClaimSettled),
    DomainFact(DomainFact),
}
```

この enum を外部に公開しない。

### 4.3 Genesis

Genesis は Cell の最初の Event である。`seq = 1` に必ず1つだけ存在する。

```rust
pub struct Genesis {
    pub origin: Origin,
    pub root: RootClaimSpec,
}

pub enum Origin {
    Root,
    Lineage {
        parent_cell: CellId,
        cutoff_seq: Seq,
        parent_digest: Digest,
        fold_version: u32,
    },
    Snapshot {
        predecessor_cell: CellId,
        cutoff_seq: Seq,
        predecessor_digest: Digest,
        seed_ref: TypedArtifactRef,
        fold_version: u32,
    },
}

pub struct RootClaimSpec {
    pub physical_id: PhysicalClaimId,
    pub stable_id: StableClaimId,
    pub key: ClaimKey,
}
```

Genesis は root Claim を implicit に open する。root Claim が open の間、Cell は Live である。root Claim が settled すると Cell は Sealed である。

### 4.4 ClaimOpened

```rust
pub struct ClaimOpened {
    pub physical_id: PhysicalClaimId,
    pub stable_id: StableClaimId,
    pub parent: Option<PhysicalClaimId>,
    pub key: ClaimKey,
    pub authority: Authority,
    pub emission: Emission,
    pub join: JoinMode,
    pub exclusivity: Exclusivity,
    pub request_ref: Option<TypedArtifactRef>,
    pub response_schema: Option<SchemaRef>,
    pub idempotency_key: Option<IdempotencyKey>,
}
```

`ClaimOpened` は Claim を open にする。

必須検査:

```text
Cell は Live
physical_id は未使用
parent がある場合、parent は open
exclusivity に違反しない
emission と idempotency_key の整合性がある
request_ref の schema digest が明示されている
```

### 4.5 ClaimSettled

```rust
pub struct ClaimSettled {
    pub physical_id: PhysicalClaimId,
    pub by: AuthorityProofRepr,
    pub outcome: Outcome,
    pub result_ref: Option<TypedArtifactRef>,
    pub effect_hint: Option<SettlementEffectHint>,
}
```

`ClaimSettled` は Claim を terminal にする。

必須検査:

```text
physical_id は存在する
Claim は open
settle は一度だけ
by は Claim.authority と整合する
outcome は by の authority class と整合する
parent / root settle には必要な join 条件が満たされている
```

`effect_hint` は `derive_effects` が過去を読まずに cancel / cascade Intent を導出するための event-local metadata である。通常は `None`。

### 4.6 DomainFact

```rust
pub struct DomainFact {
    pub domain: DomainId,
    pub kind: FactKind,
    pub attached_to: Option<PhysicalClaimId>,
    pub payload_ref: TypedArtifactRef,
}
```

DomainFact は protocol state を変えない。

DomainFact ができないこと:

```text
Claim を open する
Claim を settle する
Cell を seal する
Intent を発生させる
AuthorityProof を作る
GateSatisfiedCap を作る
OpenPermit を作る
```

DomainFact の用途:

```text
transcript part
streaming delta
reasoning delta
tool input delta
patch metadata
usage/cost
todo update
mailbox message
review note
permission prompt text
summary metadata
UI marker
```

---

## 5. Claim protocol

### 5.1 Claim state

fold 後の Claim state:

```rust
pub enum ClaimState {
    Open(OpenClaimState),
    Settled(SettledClaimState),
}

pub struct OpenClaimState {
    pub meta: ClaimMeta,
    pub opened_at: Seq,
}

pub struct SettledClaimState {
    pub meta: ClaimMeta,
    pub opened_at: Seq,
    pub settled_at: Seq,
    pub outcome: Outcome,
}

pub struct ClaimMeta {
    pub physical_id: PhysicalClaimId,
    pub stable_id: StableClaimId,
    pub parent: Option<PhysicalClaimId>,
    pub key: ClaimKey,
    pub authority: Authority,
    pub emission: Emission,
    pub join: JoinMode,
    pub exclusivity: Exclusivity,
    pub response_schema: Option<SchemaRef>,
}
```

### 5.2 Authority

```rust
pub enum Authority {
    Kernel,
    Responder(AllowedResponder),
}

pub enum AllowedResponder {
    Executor(ExecutorId),
    Cell(CellId),
    User,
    Timer,
}
```

Authority proof は外部から作れない。

```rust
pub struct AuthorityProof(...);        // opaque
pub struct ResponderProof<R>(...);     // opaque
pub struct KernelCap(...);             // opaque
```

### 5.3 Outcome

Responder が作れる outcome と Kernel が作れる outcome は型で分ける。

```rust
pub enum ResponderOutcome {
    Fulfilled,
    Failed,
}

pub enum KernelOutcome {
    Cancelled,
    TimedOut,
    Moved {
        to_cell: CellId,
        to_claim: PhysicalClaimId,
    },
    Sealed {
        reason: SealReason,
        successor: Option<CellId>,
    },
}

pub enum Outcome {
    Responder(ResponderOutcome),
    Kernel(KernelOutcome),
}
```

公開 API では responder 用 settle 関数は `ResponderOutcome` しか受けない。`Moved`、`TimedOut`、`Cancelled`、`Sealed` は Kernel capability がなければ作れない。

### 5.4 Emission

```rust
pub enum Emission {
    None,
    IssueIntent(IssueIntentSpec),
    AdoptExisting(AdoptSpec),
}

pub struct IssueIntentSpec {
    pub destination: Destination,
    pub request_ref: TypedArtifactRef,
    pub idempotency_key: IdempotencyKey,
}

pub struct AdoptSpec {
    pub original_intent_id: IntentId,
    pub previous_physical_claim: PhysicalClaimId,
}

pub enum Destination {
    Executor(ExecutorId),
    Cell(CellId),
    User,
    Timer,
}
```

`derive_effects` は `Emission::IssueIntent` だけから Intent を生成する。

```text
Emission::None          -> no Intent
Emission::IssueIntent   -> Intent
Emission::AdoptExisting -> no Intent
```

`AdoptExisting` から Intent を再発行する経路は存在しない。

### 5.5 JoinMode

```rust
pub enum JoinMode {
    Detached,
    Required,
    Race { group: JoinGroupId },
    Quorum { group: JoinGroupId, n: NonZeroUsize },
    DeadlineFor { target: PhysicalClaimId },
}
```

parent Claim を settle するには `GateSatisfiedCap<parent>` が必要である。

`GateSatisfiedCap` は fold projection が以下を満たす場合だけ発行する。

```text
Required child がすべて settled
Race group のいずれかが settled
Quorum group が n 件 settled
Deadline timer が settled
```

### 5.6 Exclusivity

```rust
pub enum Exclusivity {
    None,
    OpenExclusive(ExclusionKey),
    EverExclusive(ExclusionKey),
}
```

scope は原則として `(cell_id, parent_claim_id, key)` である。必要に応じて `ExclusionScope` を explicit に持たせる。

```rust
pub enum ExclusionScope {
    Cell,
    ParentClaim(PhysicalClaimId),
    StableClaim(StableClaimId),
}
```

`OpenPermit` が発行されない限り、exclusive Claim は open できない。

---

## 6. ProtocolState と fold

### 6.1 ProtocolState

```rust
pub struct ProtocolState {
    pub cell_id: CellId,
    pub last_seq: Seq,
    pub root: PhysicalClaimId,
    pub cell_life: CellLife,
    pub claims: ClaimMap,
    pub stable_heads: StableHeadMap,
    pub open_by_parent: ParentIndex,
    pub settled_by_parent: ParentIndex,
    pub exclusion_index: ExclusionIndex,
    pub join_index: JoinIndex,
}

pub enum CellLife {
    Live,
    Sealed {
        reason: SealReason,
        successor: Option<CellId>,
    },
}
```

`ProtocolState` は Event log の fold 結果である。永続化してよいが canonical source ではない。

### 6.2 fold

```rust
pub fn fold(events: &[Event]) -> ProtocolState;
```

`fold` は既に妥当な Event log を前提にした高速 fold である。通常 replay では `fold_checked` を使う。

### 6.3 fold_checked

```rust
pub fn fold_checked(events: &[Event]) -> Result<ProtocolState, LogCorruption>;
```

`fold_checked` が検査すること:

```text
seq 連続性
prev_digest / event_digest 整合性
Genesis が seq=1 に1つだけ
未知 event_schema_version reject
未知 fold_version reject
physical_id 二重 open reject
存在しない Claim settle reject
二重 settle reject
wrong authority settle reject
responder が kernel outcome を持つ Event reject
parent が open でない child open reject
Sealed Cell の通常 Event reject
exclusivity violation reject
handoff Moved / AdoptExisting 整合性の局所検査
DomainFact が protocol state を変えないこと
```

DB 直接改竄、canonical bytes 破損、未知 version、digest 不一致は `fold_checked` で検出する。

---

## 7. Command pipeline

### 7.1 WireCommand

外部入力はすべて `WireCommand` である。

```rust
pub struct WireCommand {
    pub cmd_id: CmdId,
    pub target_cell: CellId,
    pub claim: Option<PhysicalClaimId>,
    pub stable_claim: Option<StableClaimId>,
    pub idempotency_key: Option<IdempotencyKey>,
    pub observed_revision: Option<Seq>,
    pub payload: WireCommandPayload,
    pub responder_claim: Option<ResponderClaim>,
}
```

`WireCommand` は信用しない。decode できても状態遷移には入れない。

### 7.2 CheckedCommand

```rust
pub struct CheckedCommand(...); // opaque
```

`CheckedCommand` は、`ProtocolState` と `WireCommand` を検証して作る。

```rust
pub fn check_command(
    state: &ProtocolState,
    cmd: WireCommand,
) -> Result<CheckedCommand, Reject>;
```

検証項目:

```text
cmd_id idempotency
observed_revision stale check
Cell が存在する
Cell が Live である必要がある command では Live
Claim が存在する
Claim が open
StableClaimId の current head と一致
responder_claim が authority と一致
schema / payload ref の整合性
join / exclusivity に必要な permit が発行可能
```

### 7.3 CommandPayload

core の CommandPayload は Claim 操作に限定する。

```rust
pub enum CommandPayload {
    OpenClaim(OpenClaimRequest),
    SettleClaim(SettleClaimRequest),
    MoveClaims(MoveClaimsRequest),
    RecordFact(RecordFactRequest),
    NewCell(NewCellRequest),
}
```

#### OpenClaim

```rust
pub struct OpenClaimRequest {
    pub parent: Option<PhysicalClaimId>,
    pub stable_id: StableClaimId,
    pub key: ClaimKey,
    pub authority: Authority,
    pub emission: Emission,
    pub join: JoinMode,
    pub exclusivity: Exclusivity,
    pub request_ref: Option<TypedArtifactRef>,
    pub response_schema: Option<SchemaRef>,
}
```

#### SettleClaim

```rust
pub struct SettleClaimRequest {
    pub physical_id: PhysicalClaimId,
    pub outcome: RequestedOutcome,
    pub result_ref: Option<TypedArtifactRef>,
}
```

`RequestedOutcome` は validation 後に `ResponderOutcome` または `KernelOutcome` のどちらかへ落ちる。

#### MoveClaims

handoff / compaction 用。

```rust
pub struct MoveClaimsRequest {
    pub successor_cell: CellId,
    pub snapshot_seed_ref: TypedArtifactRef,
    pub predecessor_cutoff_seq: Seq,
    pub predecessor_digest: Digest,
    pub moves: Vec<ClaimMove>,
}

pub struct ClaimMove {
    pub old_physical: PhysicalClaimId,
    pub new_physical: PhysicalClaimId,
    pub stable_id: StableClaimId,
}
```

#### RecordFact

```rust
pub struct RecordFactRequest {
    pub domain: DomainId,
    pub kind: FactKind,
    pub attached_to: Option<PhysicalClaimId>,
    pub payload_ref: TypedArtifactRef,
}
```

---

## 8. decide と DecidedBatch

### 8.1 DecisionContext

```rust
pub struct DecisionContext<'a> {
    pub primary: &'a ProtocolState,
    pub secondary: Vec<&'a ProtocolState>,
}
```

通常 command は `primary` だけを使う。handoff / multi-cell command は複数 state または new-cell reservation を使う。

### 8.2 decide

```rust
pub fn decide(
    ctx: DecisionContext<'_>,
    cmd: CheckedCommand,
) -> Result<DecidedBatch, Reject>;
```

`decide` は純粋である。IO を行わない。Intent を返さない。

### 8.3 DecidedBatch

`DecidedBatch` は atomic append 単位である。単一 Cell でも複数 Cell でも同じ型を使う。

```rust
pub struct DecidedBatch(...); // opaque

struct DecidedBatchInner {
    appends: Vec<CellAppend>,
}

struct CellAppend {
    cell_id: CellId,
    expected_next_seq: Seq,
    expected_prev_digest: Option<Digest>,
    events: Vec<Event>,
}
```

store は `expected_next_seq` と `expected_prev_digest` を transaction 内で検証する。ずれた場合は append しない。

### 8.4 Event construction

Event construction は transition builder だけが行う。

```rust
fn open_claim(tx: &mut Tx<Live>, permit: OpenPermit, spec: ClaimSpec) -> Event;
fn settle_by_responder<R>(tx: &mut Tx<Live>, claim: OpenClaimCap<R>, proof: ResponderProof<R>, outcome: ResponderOutcome) -> Event;
fn settle_by_kernel(tx: &mut Tx<Live>, claim: OpenClaimCapAny, cap: KernelCap, outcome: KernelOutcome) -> Event;
fn record_fact(tx: &mut Tx<Live>, spec: DomainFactSpec) -> Event;
```

handler が `EventKind::ClaimSettled { ... }` を直接書くことは禁止する。

---

## 9. Capability / typestate API

### 9.1 基本型

```rust
pub struct Tx<'s, Life> {
    state: &'s ProtocolState,
    _life: PhantomData<Life>,
}

pub enum Live {}
pub enum Sealed {}

pub struct ClaimCap<'tx, Phase, Auth> {
    id: PhysicalClaimId,
    _phase: PhantomData<Phase>,
    _auth: PhantomData<Auth>,
    _borrow: PhantomData<&'tx mut ()>,
}

pub enum Open {}
pub enum Settled {}

pub enum ByKernel {}
pub struct ByResponder<R>(PhantomData<R>);
```

`ClaimCap` は `Clone` / `Copy` 不可。

### 9.2 capability 発行

```rust
fn live_tx(state: &ProtocolState) -> Result<Tx<Live>, Reject>;
fn open_claim_cap(tx: &mut Tx<Live>, id: PhysicalClaimId) -> Result<ClaimCap<Open, _>, Reject>;
fn responder_proof<R>(state: &ProtocolState, cmd: &WireCommand) -> Result<ResponderProof<R>, Reject>;
fn kernel_cap(cmd: &CheckedCommand) -> Option<KernelCap>;
fn transfer_cap(cmd: &CheckedCommand) -> Option<TransferCap>;
fn gate_satisfied(tx: &Tx<Live>, parent: PhysicalClaimId) -> Result<GateSatisfiedCap, Reject>;
fn open_permit(tx: &Tx<Live>, spec: &ClaimSpec) -> Result<OpenPermit, Reject>;
```

### 9.3 コンパイル不能にする更新

public API から以下を書けないようにする。

```text
Event の手作り append
DecidedBatch 偽造
Sealed Cell への ClaimOpened
Claim 二重 settle
wrong responder settle
responder による Moved/TimedOut/Cancelled/Sealed
unmet join の parent settle
exclusivity 違反 ClaimOpened
handoff 後の旧 Claim 再開
AdoptExisting からの Intent 再発行
DomainFact による protocol state 変更
```

外部 wire 入力の不正は compile-time ではなく `CheckedCommand` 生成時に reject する。

---

## 10. derive_effects と Intent

### 10.1 Intent

```rust
pub struct Intent {
    pub intent_id: IntentId,
    pub target: Destination,
    pub claim: PhysicalClaimId,
    pub stable_claim: StableClaimId,
    pub idempotency_key: IdempotencyKey,
    pub payload_ref: TypedArtifactRef,
}
```

### 10.2 derive_effects

```rust
pub fn derive_effects(committed: &[Event]) -> Vec<Intent>;
```

入力は commit 済み Event だけである。uncommitted draft や state には依存しない。

導出規則:

```text
ClaimOpened { emission: IssueIntent }   -> Intent
ClaimOpened { emission: None }          -> no Intent
ClaimOpened { emission: AdoptExisting } -> no Intent
DomainFact                              -> no Intent
Genesis                                 -> no Intent
ClaimSettled                            -> effect_hint がある場合のみ Intent
```

`ClaimSettled` から cancel/cascade Intent が必要な場合、必要な宛先・idempotency・payload ref は `effect_hint` に event-local に含める。`derive_effects` は過去ログを読まない。

### 10.3 Outbox

outbox は `derive_effects` の materialized projection である。canonical ではない。

shell は append transaction 内で、committed Event に対する Intent を outbox に enqueue する。

```text
append Event
record inbox consumed
derive_effects(committed events)
insert outbox intents
commit
```

replay 時は Event log から同じ Intent を再生成できる。

---

## 11. Handoff / compaction

### 11.1 概要

Handoff は Cell の継続を新 Cell へ移す atomic protocol である。compaction は Snapshot seed を伴う Handoff である。

mid-task handoff は必須機能である。open Claim が存在しても handoff できる。

### 11.2 Handoff batch

handoff は単一 `DecidedBatch` に複数 Cell append を含める。

```text
old cell:
  open Claim* -> ClaimSettled(KernelOutcome::Moved { to_cell, to_claim })
  root Claim  -> ClaimSettled(KernelOutcome::Sealed { reason: Handoff, successor })

new cell:
  Genesis(Origin::Snapshot { predecessor, cutoff, digest, seed_ref })
  moved Claim* -> ClaimOpened { same stable_id, emission: AdoptExisting }
```

この batch は shell が1 SQLite transaction で append する。

### 11.3 Handoff constraints

```text
old Cell は Live である
successor CellId は未使用
predecessor_cutoff_seq / predecessor_digest が現在 state と一致する
moved old Claim は open
new Claim は same StableClaimId を持つ
new Claim は AdoptExisting であり IssueIntent ではない
root Claim の Sealed outcome は successor を持つ
batch 全体が atomic
```

### 11.4 current head routing

shell は以下の projection を materialize してよい。

```text
StableClaimId -> (CellId, PhysicalClaimId)
PhysicalClaimId -> StableClaimId
CellId -> successor CellId
```

canonical truth は Event log である。

古い physical Claim 宛に結果が届いた場合:

```text
old Claim が open       -> その Cell に配送
old Claim が Moved      -> stable head を辿り current physical へ配送、または stale reject
old Claim が terminal済 -> reject / dedup
```

### 11.5 summarizer

要約生成は core 外である。

handoff engine は summary artifact を作り、`TypedArtifactRef` として `MoveClaimsRequest.snapshot_seed_ref` に渡す。core は summary の内容を読まない。

---

## 12. Fork / undo / lineage

### 12.1 Undo

Undo は読み取り操作である。既存 log を変更しない。

```text
undo_view = fold(parent_events[..cutoff_seq])
```

### 12.2 Fork

Fork は `Genesis(Origin::Lineage)` を持つ新 Cell である。

```text
new cell:
  Genesis(Lineage { parent_cell, cutoff_seq, parent_digest, fold_version })
```

shell は lineage-aware loading で parent prefix と child log を組み立て、core fold に渡す。

core は他 Cell の log を直接読まない。

---

## 13. Shell architecture

### 13.1 実行モデル

MVP は単一プロセス・単一 writer thread。

```text
one process
one writer thread
one SQLite database
WAL mode
flock single-instance lock
```

### 13.2 SQLite tables

最小 schema:

```sql
CREATE TABLE event_log (
  cell_id TEXT NOT NULL,
  seq INTEGER NOT NULL,
  event_schema_version INTEGER NOT NULL,
  fold_version INTEGER NOT NULL,
  prev_digest BLOB,
  event_digest BLOB NOT NULL,
  payload BLOB NOT NULL,
  PRIMARY KEY (cell_id, seq)
);

CREATE TABLE inbox (
  cmd_id TEXT PRIMARY KEY,
  cell_id TEXT NOT NULL,
  payload BLOB NOT NULL,
  status TEXT NOT NULL,
  result_digest BLOB
);

CREATE TABLE outbox (
  intent_id TEXT PRIMARY KEY,
  cell_id TEXT NOT NULL,
  claim_id TEXT NOT NULL,
  idempotency_key TEXT NOT NULL,
  target TEXT NOT NULL,
  payload BLOB NOT NULL,
  status TEXT NOT NULL,
  attempts INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE artifact (
  artifact_ref BLOB PRIMARY KEY,
  schema_ref TEXT NOT NULL,
  schema_digest BLOB NOT NULL,
  content_digest BLOB NOT NULL,
  bytes BLOB NOT NULL
);

CREATE TABLE projection_claim_head (
  stable_claim_id TEXT PRIMARY KEY,
  cell_id TEXT NOT NULL,
  physical_claim_id TEXT NOT NULL,
  source_seq INTEGER NOT NULL
);
```

projection table は再構築可能である。

### 13.3 append transaction

通常 command:

```text
1. inbox cmd_id を dedup
2. 対象 Cell log を load
3. fold_checked
4. WireCommand -> CheckedCommand
5. decide -> DecidedBatch
6. expected_next_seq / digest 検証
7. event_log insert
8. artifact insert/upsert
9. derive_effects(committed events)
10. outbox insert/upsert
11. projection 更新
12. commit
```

handoff command は step 6-11 を複数 Cell に対して同一 transaction で行う。

### 13.4 crash recovery

起動時:

```text
SQLite WAL recovery
全 Cell または dirty Cell を fold_checked
outbox pending / in_progress を再駆動
projection_claim_head を再構築または検証
inbox consumed を尊重して command dedup
```

### 13.5 配送

Intent delivery は at-least-once。

```text
outbox pending -> executor/user/cell/timer adapter
result -> WireCommand -> inbox
```

同じ `idempotency_key` の再送は許される。外部 side effect の exactly-once は保証しない。executor が idempotency key を尊重する契約に依存する。

---

## 14. Codec / digest / versioning

### 14.1 canonical codec

永続化される protocol 構造は手書き canonical codec を使う。

規則:

```text
固定タグ
固定フィールド順
長さ前置
big endian
map は key sort または禁止
float は禁止または canonical encoding
implicit default 禁止
unknown field reject
unknown version reject
```

`serde_json::Value` は protocol state に入れない。

### 14.2 digest

digest は domain と version を含める。

```text
digest = H(domain || version || canonical_bytes)
```

用途:

```text
event_digest
prev_digest
parent_digest
predecessor_digest
schema_digest
content_digest
fold input digest
```

### 14.3 version

```text
event_schema_version
fold_version
artifact codec_version
schema version
```

未知 version は reject。暗黙 upcast はしない。migration が必要な場合は明示的な offline migration tool を core 外に置く。

---

## 15. core 外の機能配置

core に入れないもの:

```text
LLM provider
model catalog / pricing / fallback
tool executor
MCP / LSP / browser
shell command execution
permission rule evaluation
approval UI
agent prompt / role / skill
hook system
team runtime policy
mailbox semantics
todo semantics
transcript rendering
streaming delta rendering
patch display
compaction summary generation
overflow threshold
SQLite implementation
outbox runner
TUI / CLI / HTTP / SDK
installer / telemetry / share
```

これらは次のどれかとして実装する。

```text
Executor
Pure policy
Cell kind
Projection
UI adapter
Shell adapter
```

### 15.1 表現対応

```text
session
  Cell

turn
  Claim(key=agent.step, exclusivity=OpenExclusive(active-step))

assistant final output
  Claim(key=assistant.final, exclusivity=EverExclusive(assistant.final), emission=None)

LLM call
  Claim(authority=Executor(model), emission=IssueIntent)

tool call
  Claim(authority=Executor(tool), emission=IssueIntent)

approval / question
  Claim(authority=User, emission=IssueIntent)

timer
  Claim(authority=Timer, emission=IssueIntent)

subagent
  child Cell + Claim(authority=Cell(child), emission=IssueIntent)

parallel tools
  multiple Required child Claims

background task
  Detached child Claim

review quorum
  Quorum child Claims

race
  Race child Claims

compaction
  Snapshot Genesis + Moved/AdoptExisting

fork
  Genesis(Lineage)

undo
  prefix fold

transcript stream
  DomainFact

patch / usage / todo / mailbox
  DomainFact または専用 Cell kind
```

---

## 16. 検証計画

### 16.1 compile-fail tests

`trybuild` で以下を compile-fail にする。

```text
EventKind を外部 crate から construct
Event を手作り
DecidedBatch を手作り
Store.append に raw Event を渡す
ClaimCap を clone/copy
OpenClaimCap を二重 settle に使う
Responder API で KernelOutcome::Moved を渡す
Tx<Sealed> で ClaimOpened を作る
GateSatisfiedCap なしで parent settle
OpenPermit なしで exclusive Claim open
ClaimOpened<AdoptExisting> から Intent derive
DomainFact から protocol transition
```

### 16.2 unit tests

```text
Genesis は seq=1 のみ
physical_id 二重 open reject
unknown claim settle reject
二重 settle reject
wrong responder reject
responder kernel outcome reject
parent closed child open reject
required child 未完了 parent settle reject
race / quorum / deadline gate
exclusivity open/ever
DomainFact が ProtocolState を変えない
IssueIntent だけが Intent を生む
AdoptExisting は Intent を生まない
```

### 16.3 property tests

```text
fold determinism
canonical codec roundtrip
event digest stability
append/replay equivalence
command idempotency
outbox regeneration equivalence
random command sequence で invariant 維持
handoff move/adopt 後 current head 一意性
late result redirect/reject
fork prefix fold equivalence
crash point fuzzing
```

### 16.4 golden tests

```text
Event canonical bytes golden
Digest golden
Genesis/ClaimOpened/ClaimSettled/DomainFact codec golden
Snapshot seed reference golden
fold_version mismatch reject golden
```

---

## 17. MVP 実装範囲

### 17.1 core MVP

```text
ids / digest / canonical codec
Event envelope
Genesis / ClaimOpened / ClaimSettled / DomainFact
ProtocolState / fold_checked
WireCommand / CheckedCommand
capability API
DecidedBatch
derive_effects
single-cell decide
multi-cell MoveClaims decide
handoff current-head projection
```

### 17.2 shell MVP

```text
SQLite event_log / inbox / outbox / artifact
single writer thread
append transaction
outbox runner
cell command router
timer adapter
current-head projection
handoff atomic transaction
recovery replay
```

### 17.3 product slice MVP（core 外）

```text
Transcript DomainFact projection
minimal model executor adapter
minimal tool executor adapter: read/write/edit/shell/grep/glob
user approval adapter
compaction summarizer adapter
basic CLI projection
```

---

## 18. 禁止事項

core で禁止すること:

```text
Event variant を feature ごとに増やす
closed per-tool payload enum を protocol に入れる
LLM provider 固有型を core に入れる
tool input/output を core が decode する
UI state を source of truth にする
DomainFact で protocol state を変える
Event append 以外の状態更新経路を作る
Intent を decide から直接返す
outbox を canonical state にする
handoff を非 atomic に commit する
AdoptExisting から外部要求を再送する
unknown version を黙って受け入れる
unsafe を使う
```

---

## 19. 保証範囲

### 19.1 コンパイル不能または到達不能にするもの

```text
Event 偽造
DecidedBatch 偽造
Sealed Cell 追記
Claim 二重 settle
wrong responder settle
responder による Moved/TimedOut/Cancelled/Sealed
unmet join の parent settle
exclusive Claim の二重 open
assistant.final 二重確定
handoff 後の旧 Claim 再開
AdoptExisting からの Intent 再発行
Event/Intent dual-write
DomainFact による protocol mutation
```

### 19.2 runtime reject するもの

```text
不正 WireCommand
存在しない ClaimId
stale observed_revision
stale PhysicalClaimId
schema mismatch
idempotency 重複
responder identity 不一致
handoff expected digest 不一致
```

### 19.3 検出するもの

```text
DB 直接改竄
canonical bytes 破損
digest 不一致
unknown event_schema_version
unknown fold_version
seq gap / duplicate
```

### 19.4 保証しないもの

```text
外部 API の物理 exactly-once
外部 process の確実な停止
executor が idempotency key を尊重すること
外部 responder identity の認証そのもの
UI projection reader のバグ不在
OS / filesystem / network の正当性
```

外部副作用の exactly-once は不可能である。core は at-least-once delivery、idempotency key、terminal-once までを提供する。

---

## 20. 最終構造

実装上の最終構造:

```text
fzkcode-core
  ids
  digest
  codec
  artifact_ref
  event
  claim
  state
  command
  caps
  decide
  fold
  effects
  reject
  testkit

fzkcode-shell
  sqlite_store
  writer
  inbox
  outbox
  artifact_store
  router
  recovery
  projections
  handoff_commit

outside
  executors
  policies
  cell kinds
  UI adapters
```

core の protocol はこれだけである。

```text
Genesis
ClaimOpened
ClaimSettled
DomainFact
```

Claim は一度だけ open され、一度だけ settle される。settle できる主体は authority で決まる。handoff は Claim の `Moved` と `AdoptExisting` で表す。Intent は `IssueIntent` ClaimOpened からだけ生まれる。DomainFact は protocol state を変えない。

この構造により、fzkcode は特定の coding agent 製品の機能列挙ではなく、任意の coding-agent 動作を壊れない状態遷移として表現する核になる。
