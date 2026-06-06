# ARCHITECTURE.md

> このドキュメントは fzkcode の **設計（アーキテクチャ）層** を定める。
> 抽象モデル（なぜ・何を）は [`CONCEPT.md`](./CONCEPT.md)、ビルド規約・ハード制約は
> [`AGENTS.md`](./AGENTS.md) にある。本書はその中間粒度——「具体的にどんな型・どんな機構で
> 成立させるか」——を扱い、実装計画（`.omo/plans/*.md`）の直接の入力になる。
>
> **本書は自己充足である。** この設計に至った議論の経緯を知らない読者でも、`CONCEPT.md` と
> 本書だけで実装計画を作れるよう、決定・根拠・型語彙・検証基準をすべて含める。

---

## 0. 30秒サマリ

fzkcode は「**間違った状態を、構造的に書けなくする**」エージェント基盤である。注意深いコーディングで
バグを避けるのではなく、**型と所有権で不正な状態遷移をコンパイル不能/到達不能にする**。

中核は小さい:

- **3つの名詞**: Event（確定した事実）, Cell（単一書き手のイベント列）, Message（Command=入力 / Intent=外向き要求）
- **2つの純粋関数**: `decide(state, command) -> Event[] | Reject`（唯一の書き込み門）, `fold(events) -> X`（状態・投影の導出）
- **5つの不変条件**: L（単一書き手・追記専用・全順序・不変・状態は fold のみ）, W（Event は decide からのみ）, D（決定的全 fold）, I（少なくとも一度配送・冪等鍵ごとに作用一度）, C（相関は一度だけ終端化）

`core` クレートはこの中核を**純粋**に実装する（IO/clock/random/async/通常依存なし、`#![forbid(unsafe_code)]`）。
`shell` クレートが IO（SQLite 永続化・単一書き込みスレッド・配送・復旧）を担う。**機能（LLM・ツール・UI・
プランナー等）はすべて core の外側の拡張**で、Message/Event の封筒でのみ接続する。

このアーキテクチャ文書が定義する v2 は、上記中核を**ゼロから組み直し**つつ、エージェント運用に必要な
**ターン実行・ポート（ツール/承認/質問/サブエージェント）・キャンセル・undo/fork・handoff（文脈圧縮）**
を、5不変条件を一切壊さない形で載せる。

---

## 1. 用語（最低限）

| 用語 | 意味 |
|---|---|
| **Event** | 確定した不変の事実。Cell ごとに追記専用・全順序。状態の唯一の源。 |
| **Cell** | 単一書き手の Event 列＋識別子。状態を保持せず、状態 = `fold(events)`。 |
| **Command** | Cell への入力 Message（状態を変える唯一の入力）。inbound。 |
| **Intent** | Cell から外界/他 Cell への要求 Message。outbound。結果は相関付き Command として返る。 |
| **Port** | 開いた相関（correlation）。「Intent を出して相関 Command を待つ」もの。ツール実行・承認・質問・子 Cell が全部これ。 |
| **Correlation** | 1つの Port を貫く識別子。terminal（成功/失敗/timeout/cancel/migrated）で一度だけ閉じる。 |
| **Turn** | 1回のアシスタント生成サイクル。`TurnId{epoch, turn}` で識別。 |
| **fold** | Event 列を畳んで状態や投影を作る純粋関数。`evolve`（状態）・`derive_effects`（Intent 導出）・各種 projection はすべて fold の具体例。 |
| **Projection（投影）** | fold で作る読み取り専用ビュー（会話表示・todo リスト・open port 一覧など）。 |
| **Artifact** | content-addressed（ハッシュ識別）な大きいコンテンツ（本文・要約・ツール出力・ファイル差分）。core 外に置き、Event は参照のみ持つ。 |
| **Genesis** | 各 Cell のログ先頭（seq=1）に必ず1つ置かれる「出自」Event。 |
| **Lineage（系譜）** | ある Cell が「どの親 Cell の、どの時点（cutoff）の続きか」という親子関係。 |
| **Handoff（引き継ぎ）** | 文脈圧縮。過去を要約スナップショットにして新 Cell へ移し、旧 Cell を凍結する操作。 |

---

## 2. 中心原理（この設計全体を貫く規則）

### 2.1 計算は core、組み立ては shell
> **core は「与えられた Event 列から純粋に計算する」だけ。どの Event 列を fold に渡すかを決める
> （＝組み立てる）のは shell の責務。**

この分離が本設計の最重要原理である。lineage（系譜）の縫合・cross-Cell 配送・クラッシュ復旧・
checkpoint は、すべて「**shell の組み立て戦略**」に過ぎない。`decide`/`fold` のシグネチャと純粋性は
一切変えずに、柔軟性はすべて shell 側に置く。

帰結:
- `fold` は「渡された列」に対して純粋。列が単一 Cell のものか、親[..cutoff]＋子を縫合したものかは
  `fold` の関知しない。**core 内で他 Cell のログを読むことは決してない**（読むのは shell）。
- 機能追加＝「Event/Command variant を足す（core）」＋「組み立て/IO アダプタを足す（shell 外）」。
  **4つ目の名詞を作らない。第二の書き込み経路を作らない。**

### 2.2 content は core の外（参照のみ）
Event が運ぶのは **id・型付きの小さなメタデータ・ArtifactRef** のみ。本文・推論・ツール出力・
ファイル差分・要約といった「大きい/任意の中身」は **content-addressed artifact** として core 外に置き、
Event はそのハッシュ参照だけを持つ。これにより `fold` の決定性（D）とバイト安定性が保たれ、
ログが軽量に保たれる。

### 2.3 `decide` は Intent を出さない
`decide` の出力は `Event[] | Reject` のみ。外向き Message（Intent）は **commit 済み Event** に対する
`derive_effects`（fold）からのみ生まれる。これにより「Event を書いたが Intent を送れなかった/二重送信した」
という二重書き込み問題が**構造的に**起きない（replay すれば同じ Intent が再生成される）。

### 2.4 `derive_effects` は commit 済み Event への純粋 fold のみ
`derive_effects(committed events) -> Intent[]`。**追記されたバッチ（committed rows）だけ**を入力に
取り、過去履歴を遡らない。よって「Intent を出すために必要なメタデータは、その Event 自身が運ぶ」
必要がある（後述の cascade_targets / cross-Cell payload はこの原則の帰結）。

### 2.5 W 境界（Event は decide からのみ）
`Event`・`EventKind`・`DecidedBatch`（追記可能な単位）は `pub(crate)`。外部クレートは**読み取り
アクセサ経由でのみ**参照でき、新しい Event を鋳造したり、デコードした Event をバッチに包んで
追記したりは**できない**（コンパイル不能）。`shell::store::append` は `&DecidedBatch` のみを受ける。
これが invariant W を Rust の可視性で構造的に強制する核心であり、`unsafe`・`transmute`・可視性の
緩和は**禁止**。

### 2.6 versioning と digest の規律
永続化される全 canonical 構造（Event codec・snapshot・lineage pointer）は、
**event schema version ＋ fold version ＋ digest（domain/version 付き）** を持つ。codec は
固定1バイトタグ・固定フィールド順・ビッグエンディアン・長さ前置・float/map/serde 非使用の
**手書き canonical 形式**（バイト安定・決定的）。未知バージョンはデコード時に拒否。

---

## 3. core 型語彙（v2 の最終形）

> ここに挙げる型が core の「公開された形」。フィールド名は実装時に微調整しうるが、**構造と責務は本書で固定**。

### 3.1 識別子（`ids`）
- `CellId`（呼び出し側供給の opaque 文字列。core は生成も parse もしない）
- `CmdId`, `CorrelationId`, `LogicalPortId`, `IdempotencyKey`, `ExecutorId`
- `Epoch`, `Turn`（newtype。単調比較のみ）
- **`TurnId { epoch: Epoch, turn: Turn }`**（複合ターン識別子。`turn` は epoch 内で単調増加、
  handoff の epoch bump でリセット。**active/parent turn を扱う全箇所でこれを使う**）
- `Seq`（ログ内位置。`FIRST_SEQ = 1`、`Seq::ZERO` は「イベント無し」を表す）
- `ArtifactRef`（固定幅ハッシュの newtype。content-addressed 参照）
- `Digest`（canonical エンコードの FNV 系ハッシュ。domain/version 込み）

### 3.2 State（`state`）
Cell の folded 状態。**resting（静止）境界 = `Idle` / `Completed`**、それ以外は active。

```
State =
  | Idle        { last_turn: TurnId }                  // resting。次ターン開始可
  | Generating  { turn: TurnId, output_emitted: bool } // active。生成中
  | AwaitingPorts{ turn: TurnId, output_emitted: bool,
                   open: Map<CorrelationId, OpenPortMeta> } // active。ポート待ち（複数可）
  | Completed   { last_turn: TurnId }                  // resting。ターン完了
  | Failed      { reason: FailureReason }
  | Cancelled
```

- `Idle.last_turn` の初期値は番兵 `TurnId{epoch:ZERO, turn:0}`（最初の `StartTurn` で `turn=1` になる）。
- `open` が `Map` なので**複数の同時 Port（並列ツール/子 Cell）を構造的に保持**する。
- `AwaitingPorts` は open port を持つ active 状態。**undo/fork の cutoff には使えない**（resting のみ）。

### 3.3 Event（`event`）
`EventKind`（`pub(crate)`、各 variant に `schema_version`）。content は持たず、id/turn/correlation 参照のみ。

```
EventKind =
  // 出自（必ず seq=1 に1つ。§5 参照）
  | Genesis(GenesisKind)
  // ターンのライフサイクル
  | TurnStarted   { turn: TurnId }
  | TurnOutput    { turn: TurnId }                 // アシスタント出力（本文は ArtifactRef）
  | TurnCompleted { turn: TurnId }
  // ポートのライフサイクル
  | PortOpened    { opened: PortOpened }           // payload を同梱（§3.7）
  | PortSucceeded { correlation_id, result: Option<ArtifactRef> }
  | PortFailed    { correlation_id, result: Option<ArtifactRef> }
  | PortTimedOut  { correlation_id }
  | PortCancelled { correlation_id }
  | PortMigrated  { correlation_id }               // handoff 専用の終端（§5.3）
  // タイマ/キャンセル
  | TimerFired    { correlation_id }               // 終端ではない。Deadline 述語を駆動
  | Cancelled     { cascade_targets: Vec<(CorrelationId, CellId)> } // §6
  // 監査（既定オフ）
  | RejectedEvent { reason: RejectedReason }
```

```
GenesisKind =
  | Root                                                   // 新規トップ Cell
  | Lineage  { parent_cell: CellId, cutoff_seq: Seq,
               parent_digest: Digest, fold_version: u32 }  // undo/fork（§5.2）
  | Snapshot { seed: SeedState, state_schema_version: u32,
               fold_version: u32, digest: Digest }         // handoff（§5.3, §7）
```

- `Event` は opaque public newtype（`EventKind` を包む）。`DecidedBatch` が唯一の追記単位、いずれも
  `pub(crate)` コンストラクタ。外部は読み取りアクセサのみ。

### 3.4 Command / Message（`message`）
```
CommandPayload =
  | StartTurn                                  // Idle|Completed -> Generating
  | SubmitOutput                               // -> TurnOutput（output_emitted=true）
  | CompleteTurn                               // Generating -> Completed（TurnCompleted）
  | RequestPort { logical_port_id, allowed_responder, response_schema,
                  payload: PortRequestPayload, timeout_policy, idempotency_key }
  | PortResult  { correlation_id, outcome: ResponderTerminalKind, result: Option<ArtifactRef> }
  | Cancel                                     // -> Cancelled（開いている port を全終端）
  | ForkFrom    { parent_cell, cutoff_seq, parent_digest }  // undo→fork 確定（§5.2）
```

`Command` 封筒フィールド: `cmd_id`, `cell_id`, `correlation_id: Option`, `payload`,
`observed_revision: Option`, `target_epoch: Option<Epoch>`（**検証用 claim としてのみ**。§4 の epoch は
`parent_turn.epoch` が authoritative）, `parent_turn: Option<TurnId>`, `allowed_responder_claim: Option`。

```
IntentPayload =
  | Executor(ExecutorRequest)                  // 外部 executor への要求（ツール/LLM 等）
  | Timer(TimerRequest)
  | CellCommand { command: CommandPayload, parent_correlation_id: CorrelationId,
                  responder_claim: AllowedResponder }   // cross-Cell 配送（§8.2）
```

- **Command codec は encode/digest のみ。decode は持たない**（§3.8, DI-3 の根拠）。

### 3.5 Port（`port`）
```
AllowedResponder = Cell(CellId) | Executor(ExecutorId) | User
TerminalKind          = Succeeded | Failed | TimedOut | Cancelled | Migrated   // 内部 event 用の全集合
ResponderTerminalKind = Succeeded | Failed | TimedOut | Cancelled              // responder が claim できる集合（Migrated 不可）
ResponseSchema  = （閉じた型付き enum。汎用 JSON validator ではない）
TimeoutPolicy   = None | Deadline { timer: CorrelationId }
OpenPortMeta    = { logical_port_id, allowed_responder, parent_turn: TurnId }  // epoch は parent_turn 内
PortOpened      = { correlation_id, logical_port_id, allowed_responder, response_schema,
                    payload: PortRequestPayload, timeout_policy, parent_turn: TurnId, idempotency_key }
```

- **`PortResult.outcome` は `ResponderTerminalKind` のみ受理**。`Migrated` は responder が構築できず
  （コンパイル不能）、handoff の `decide` アームだけが `PortMigrated` を mint する（§5.3, DI-4）。

### 3.6 PortRequestPayload（閉じた型付き）
ポート要求の中身。**`serde_json::Value` や `Vec<u8>` の不透明 blob は禁止**。閉じた variant のみ。

```
PortRequestPayload =
  | Echo(..) | Timer(..)            // 基礎
  | TodoUpdate(TodoUpdate)          // stateful tool の例（§9）
  | ...                            // ツール種別ごとに型付き variant を追加
```

大きいコンテンツが要る場合も blob にせず、payload 内に `ArtifactRef` を型付きで持つ。

### 3.7 PortOpened が payload を運ぶ理由
`decide` は `RequestPort` から `PortOpened` を発行する際、**`payload` を Event に同梱**する。これにより
ポート要求の中身が **commit 済みの事実としてログに残り**、(a) cross-Cell 配送が子へ要求を渡せ、
(b) todo 等の stateful-tool projection が「過去の `PortOpened(payload)` を畳む」ことで成立する。
`epoch`/`parent_turn` は **folded State から刻印**（payload からは読まない＝偽造防止）。

### 3.8 2つの純粋関数の契約
- `decide(&State, &Command) -> Decision`、`Decision = Commit(DecidedBatch) | Reject(RejectReason) | NoOp`。
  **&State と &Command だけを見る。ログや IO を読まない。Intent を出さない。**
- `fold`：`evolve(State, Event)->State`（`fold_total` / `fold_checked` の2層。checked は不正遷移を replay
  時に検出）、`derive_effects(committed events)->Intent[]`、各種 projection。すべて純粋・全域・決定的。

---

## 4. 不変条件 → 機構の対応表

| 不変条件 | 何を保証するか | v2 でどう強制するか |
|---|---|---|
| **L** | Cell ログは単一書き手・追記専用・全順序・不変、状態は fold のみ | shell の単一書き込みスレッド（1 Command = 1 SQLite transaction）、`event_log(cell_id, seq)` 主キー、過去 seq への挿入は PK 衝突。**「単一物理ファイル」ではなく「単一書き手・全順序・不変」が L の要件**（§5 の lineage 縫合はこれを満たす） |
| **W** | Event は decide からのみ | `Event`/`EventKind`/`DecidedBatch` を `pub(crate)`、append は `&DecidedBatch` のみ、trybuild の compile-fail で偽造追記が**コンパイル不能**であることを証明 |
| **D** | 同じログ ⇒ 同じ状態（clock/random/IO なし） | core 純粋・全 fold が全域決定的、canonical codec でバイト安定、fold_version/schema_version 規律 |
| **I** | 配送は少なくとも一度・冪等鍵ごとに作用一度 | outbox（idempotency-keyed）、inbox の `cmd_id` 主キー dedup、`derive_effects` が replay で同一 Intent を再生成 |
| **C** | 相関は一度だけ終端化、終端は最終、許可された応答者のみが閉じる | `PortResult` 検証順（correlation 存在 → open 確認 → responder 一致 → epoch → turn）、`Migrated` を responder から型で排除、二重終端を PortTracker が拒否 |

---

## 5. 履歴・系譜（lineage）モデル — undo / fork / handoff

これが本アーキテクチャの最も特徴的な部分。「過去への移動」「分岐」「文脈圧縮」を、ログを改変せず
不変条件を守って表現する。

### 5.1 undo（過去状態の閲覧）＝ 完全 read-only
過去状態の呼び出しは **`fold(parent_log[..=cutoff])` を計算するだけ**で、Cell も Event も書かない。
shell に「prefix だけ読む historical projection API（`WHERE cell_id=? AND seq<=cutoff`）」を置く。
そこでは inbox/outbox/`derive_effects` を**一切触らない**。これは単なる読み取りカーソルである。

### 5.2 fork（過去点から分岐して続ける）＝ Lineage genesis
ユーザが過去点から実際に**続きを書き始める**時だけ、新しい Cell を作る。

- 線形ログは cutoff の後ろに分岐を追記できない（過去改変＝L 違反）。よって **分岐は必ず新 Cell**。
  - 例外: `cutoff == head`（先端から続ける）なら分岐は起きず、**同じ Cell が続く**（新 Cell 不要）。
    ただし次 Command が現状態から合法であること（resting）が条件。
- 新 Cell の **先頭 Event = `Genesis::Lineage{parent_cell, cutoff_seq, parent_digest, fold_version}`**。
  これは**親へのポインタ1行**であり、snapshot ではない。以降は通常の `StartTurn`… を追記。
- **親リンクは必ず in-log の Event**（ログ外の可変メタデータ table や CellId 埋め込みは不可）。理由:
  「ログが唯一の真実」（L/W）。ログ外メタデータは却下済みの「可変状態の正史化」アンチパターンで、
  かつ `fold(child)` 単体の開始点が未定義になる。
- **state の materialize は shell が lineage-aware に行う**: pointer を解決し `親[..cutoff] ++ 子suffix` を
  綴じて純粋 `fold` に渡す。pointer Event 自体は state に対して no-op。`fold` は core 内で他 Cell を
  読まない（読むのは shell の組み立て）。
- **todo 等の projection はこれで「ただ畳むだけ」で復元される**（祖先の `PortOpened(payload)` が
  論理ログに含まれるため）。snapshot に投影状態を埋め込む必要はない。
- cutoff は **resting boundary（Idle/Completed）限定**。`AwaitingPorts` での fork は開きっぱなしの
  相関が親子に二重の意味を持つ C ハザードになる。
- `ForkFrom` Command の検証分業: **shell** が親 prefix を fold して digest を計算し resting 境界と
  空ターゲット（子ログが `Seq::ZERO`）を確認 → **decide** は `&State`+`&Command` だけで
  `Genesis::Lineage` を発行（親ログは読まない）。fork 等価性 `fold(child)==fold(parent[..cutoff])` は
  shell テストで検証。

### 5.3 handoff（文脈圧縮）＝ Snapshot genesis
無限に続くセッションでコンテキスト長を有界に保つための圧縮。**過去を切り離す**点が fork と異なる。

- 旧 Cell を凍結（追記不可）、in-flight ポートを `PortMigrated` で閉じる、`epoch` を bump。
- 後継 Cell の先頭 Event = **`Genesis::Snapshot{seed, ...}`**。`seed`（SeedState）は cutoff 時点の
  folded 状態と投影の**型付きスナップショット**（§7）。後継ログは self-contained（祖先を読まない）。
- 論理ポートの二層管理（logical_port_id は handoff を跨いで安定、physical instance は `(cell, epoch)`）で
  遅延結果を **epoch 比較**で旧 port のものは破棄、logical id で後継へ転送。
- 圧縮は「特別操作」ではなく「新 Cell への seed＝最初の Event」。UI 上の1セッションは複数 Cell を
  縫合した projection。

### 5.4 redo / ブランチ切替
projection/UI のみの操作。既存ログを書き換えない（新しい Event も基本不要）。Cell の木の中で
「どの head を見るか」を切り替える射影。

### 5.5 fork（系譜保持・undo）と handoff（系譜切断・圧縮）の役割分担
| 操作 | genesis | 親ログ | 主目的 |
|---|---|---|---|
| undo 閲覧 | （なし／書かない） | 読むだけ | 過去状態の確認 |
| fork | `Lineage`（ポインタ） | **保持**（論理ログに縫合） | 過去点からの分岐継続 |
| handoff | `Snapshot`（スナップショット） | **切断可**（凍結・将来 archive 可） | 文脈圧縮・履歴の有界化 |

pointer 子が依存する祖先は drop できない。drop したい系譜は先に handoff で snapshot 化して切る。

---

## 6. キャンセル（cancel cascade）

- `Cancel` Command は turn/cell 起点。`decide` は `Idle/Generating/AwaitingPorts/Completed` から
  `Cancelled` Event を commit（`Failed/Cancelled` からは冪等 NoOp）。`State::Cancelled` へ遷移。
- `AwaitingPorts` からの cancel は、同一 `DecidedBatch` 内で **`[PortCancelled×N, then Cancelled]`** の順。
  （`Cancelled` を先に畳むと後続の `PortCancelled` が終端済み状態に当たり checked replay が壊れる。
  port を先に全閉 → `Generating` に戻る → `Cancelled` で遷移、という分解で既存検証を通す。
  `fold_checked` には `{Idle, Generating, Completed} → Cancelled` のアームを追加し、
  **`AwaitingPorts → Cancelled` の直接アームは作らない**。）
- **子 Cell への cascade 対象は `Cancelled` Event 自身が運ぶ**: `cascade_targets: Vec<(CorrelationId, CellId)>`。
  `decide` が自分の `State`（`AwaitingPorts.open` の各 `OpenPortMeta` で `allowed_responder = Cell` のもの）
  から埋める。理由: `derive_effects` は追記バッチしか見ない（§2.4）ので、過去 `PortOpened` を遡れない。
  ゆえにメタデータは Event に同梱する。
- cascade は **`derive_effects` が commit 済み `Cancelled` から `Destination::Cell` の cancel Intent を
  生成**（§2.3: decide は Intent を出さない）。shell が子 writer へ `Cancel` Command として配送、
  子が再帰的に cascade。物理 executor の停止は best-effort（by-contract）。

---

## 7. content・artifact モデル

- §2.2 の通り content は core 外。`ArtifactRef`（固定幅ハッシュ）で参照。
- **snapshot（handoff seed）も同じ仕組みに乗せる**: SeedState の**構造**（State 形・resting）は型付き
  インライン（`fold` が IO せず読める）、その中の**大きい中身**（要約テキスト・投影 blob）は
  `ArtifactRef`。これで snapshot 機構と artifact 機構が一本化し、snapshot 肥大も防ぐ。
- **blob と ref の原子性（DI-6）**: artifact の bytes は **同一 writer transaction 内で** blob テーブルへ
  `INSERT OR IGNORE`（ハッシュ主キー）し、同じ transaction で ref を持つ Event を append する。
  これで「ref はあるが blob が無い（dangling ref）」が構造的に起きず、orphan も GC も不要
  （1 Command = 1 transaction の単一書き手に最も整合）。
- `fold` は bytes を読まない（ref のみ）。bytes が要る描画等は projection/UI 層が ref を解決する。

---

## 8. shell の能力（IO アダプタ層）

core を純粋に保つために、IO・組み立て・配送はすべて shell が担う。

### 8.1 基本（既存）
- SQLite(WAL) 永続化、単一書き込みスレッド（1 Command = 1 transaction: 冪等 command 消費＋Event append＋
  Intent enqueue を原子的に）、`flock` 単一インスタンスロック、outbox runner（idempotency-keyed）、
  クラッシュ復旧（fold replay ＋ 未配送 Intent の再駆動）、inbox dedup。
- テーブル: `event_log(cell_id, seq, payload, PK(cell_id,seq))`, `inbox(cmd_id PK,...)`,
  `outbox(intent_id PK,...)`, `artifact(content_hash PK, bytes)`, `snapshot(...任意...)`。

### 8.2 v2 で追加する能力
- **lineage-aware load/recovery**: Cell ロード時に `Genesis` を読み、`Lineage` なら親を再帰解決し
  `親[..cutoff] ++ 子` を綴じて fold に渡す。`parent_digest` と `fold_version` を検証、祖先不在/digest
  不一致は復旧エラー/隔離。`Snapshot` なら seed から開始（self-contained）。
- **prefix-read（historical projection）API**: `WHERE cell_id=? AND seq<=cutoff`。副作用なし（undo 閲覧用）。
- **writer state-cache 契約**: writer は `step()`（decide+evolve 合成）の `next_state` をコミット後にキャッシュ。
  lineage Cell は core 単体で親状態を作れないので、**fork-commit 後にキャッシュを lineage-fold 結果で
  seed** する特別処理が要る。
- **checkpoint**: 深い系譜の replay コストを抑えるため、shell が定期的に `Snapshot`（restore 境界）を
  打ち、fold の起点を近傍に置く。**core fold は不変**（shell が「snapshot 起点＋suffix」を渡すだけ）。
  これで「undo/fork 多用」と「replay 有界」を両立。
- **cross-Cell router**: `Destination::Cell` Intent（`IntentPayload::CellCommand`）を対象 Cell の writer へ
  `Command` として投入。子完了で親へ `PortResult` Command を derive して相関を閉じる。
  **直接 cross-Cell append はしない**（各 Cell は自分の writer 経由のみ＝L 維持）。親子相関は
  `parent_cell`/`parent_correlation_id`/`child_cell`/`child_cmd_id` で保持。

---

## 9. 拡張モデル

すべての拡張は Message/Event 封筒でのみ接続し、3種のいずれか:

- **Impure executor**（任意言語・外部 IO）: LLM provider、ツールランナー、MCP、shell、browser 等。
  `Executor` 宛 Intent を受け、結果を `PortResult` Command で返す。
- **Pure policy**（決定的・versioned・IO/clock/random なし・replay 互換）: モデルルーティング、authz、
  プランナーポリシー、継続トリガ述語等。
- **Cell kind**（独自の decide/fold を持つ新サブシステム）: プランナー、reviewer、memory、mailbox、
  task-list、handoff summarizer 等。

**条件**: 結果は必ず Command で返す（失敗も）、Intent には冪等鍵を載せる、projection のみ読む、
Event ログを直接変更しない・状態を直書きしない・終端を再クローズしない・core に clock/random/IO を
入れない。**4つ目の名詞を作らない。**

ツール/承認/質問/サブエージェントはすべて Port（§1）として統一的に表現される:
- ツール = `Executor` responder の Port
- 承認/質問 = **`User` responder の Port（zero-Intent）**。UI が open-port projection を読み、人間の回答が
  `PortResult` Command として返る。
- サブエージェント = `Cell` responder の Port（子 Cell を spawn）。

**stateful tool（例: todo）** は「**in-Cell Event として表現**」する: todo 更新は `TodoUpdate` payload を
持つ通常の Port で、todo リストは `PortOpened(payload)` を畳む projection。side table を作らない。
これにより undo/fork で会話と一緒に**自動でロールバック**する（§5.2）。

---

## 10. 検証ゲート（「何を証明するか」持ち越し仕様）

> v2 はゼロから組み直すが、**何を証明すべきか**は既存実装で確立した水準を引き継ぐ。これは
> 実装計画の Definition of Done であり、品質の客観ゲートである。

### 10.1 5つの不変モジュール（mutation gate 対象）
`decide`, `evolve`, `derive_effects`, `projection`, `await_predicate` の5つが L/W/D/I/C を符号化する。
**`cargo mutants --in-place -- --package core` で 0 missed mutants（生存者ゼロ）が必須ゲート**。
（`reducer` 等その他のモジュールは影響ファイルとして扱うが、mutation gate の対象は**この5つに限定**。
スコープ拡大はしない。）

### 10.2 リリースゲート（不変モジュールに触る全タスク）
```
cargo fmt
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo mutants --in-place -- --package core   # 0 missed mutants
```

### 10.3 新 variant ごとに要求するもの（種別で条件付け）
- **Event variant**: canonical codec アーム＋codec round-trip＋golden-bytes（**所有モジュール内の
  `#[cfg(test)]` ユニットテスト**。`Event` は `pub(crate)` ゆえ `tests/support` では生成不可）＋`evolve`
  アーム＋trybuild の W 境界 compile-fail ケース＋**駆動 Command の** proptest generator（`tests/support`）。
  Event レベルのプロパティは `decide` 経由で駆動する。
- **Command variant**: canonical encode＋digest 差分テスト＋proptest generator のみ（**decode/evolve 不要**。
  Command は replay 対象でない＝復旧は commit 済み Event を fold するだけ）。
- **enum payload**（`PortRequestPayload` 等）: codec＋golden＋**blob 拒否の trybuild**（不透明 payload が
  コンパイル不能であることを固定）。

### 10.4 証明すべき不変条件プロパティ / モデル / メタモルフィック関係
（既存スイート＋CONCEPT 由来。**コードではなく「何を assert するか」の意図**として持ち越す。
mutation gate は変異被覆を測るが、どの高レベルシナリオを選ぶかは別途明示が要るため。）

- **L**: 単一書き手・全順序・追記専用。過去 seq への挿入は拒否。`fold(child)==fold(parent[..cutoff])`
  （fork 等価性）。fork 後に親ログがバイト不変。
- **W**: 偽造追記が**コンパイル不能**（trybuild、0 ケースでも exit 0 の harness）。
- **D**: 同一ログの二度の fold が一致。State/projection に生 bytes が現れない（ref のみ）。
  全 codec の round-trip＋golden-bytes 安定。
- **I**: 重複 Command が inbox で 1 行に collapse。replay が同一 Intent を再生成（決定的 idempotency 鍵）。
  outbox の effect-once。
- **C**: 終端は一度だけ。許可された responder のみが閉じる（responder 不一致 → reject）。
  二重終端不可。`PortResult{User}` を Executor port に出すと reject。**responder は `Migrated` を
  構築できない**（型）。post-terminal/stale-epoch Command の reject。
- **ターン**: 1ターン1アシスタント出力（2度目の `SubmitOutput` を reject）、最大1 in-flight ターン、
  `TurnId` が epoch 内で単調。
- **キャンセル**: 全 open port が `PortCancelled`、`Cancelled.cascade_targets` が Cell-responder の
  子だけを列挙、cascade が effect-once、cancel と同時 success のレースが単一書き手で直列化。
- **lineage/handoff**: `Genesis` は index0 のみ（それ以外は ReplayError）、resting-only cutoff、
  handoff 後の旧 epoch Command は `StaleEpoch`、`Migrated` は最終・二度 migrate 不可、遅延結果の
  logical-id 転送、クラッシュ中の handoff/fork を復旧が完了。
- **crash recovery**: 任意の commit 境界での kill から fold replay ＋ 未配送 Intent 再駆動で一貫復元。
  artifact は blob→ref 順で、committed ref は必ず解決（dangling ref 無し）。

### 10.5 E2E witness
各マイルストーンに `cargo run --example <name>`（exit 0 ＋ assertion）を置く。例は
**一時 DB を自動生成して引数不要**にする（CI/並列/cleanup の安定性。zero-intervention 方針）。

---

## 11. 非目標（このアーキテクチャの範囲外・延期）

core 基盤と最小の縦スライスに集中するため、以下は**この設計の対象外**（将来 executor/policy/UI 拡張
として追加）:

- 23 provider 全対応・models.dev 取り込み・詳細 pricing
- フル TUI（palette/themes/keybindings/mouse）、40+ slash コマンド
- MCP の OAuth/PKCE/3-tier、LSP 38 server 全対応・call hierarchy
- remote sharing / 双方向 sync、category フルマトリクス、team mode、browser、PR 自動化
- 実 LLM provider・実ツールアダプタ（縦スライスは stub executor＋in-Cell todo で実証）

スキーマは **greenfield・加算的**（保存済み本番ログ無し、dev DB は wipe 可、upcaster 枠組みは作らない。
最小規律＝未知バージョン拒否のみ）。

---

## 12. 設計判断の確定表

> 本書に至る検討で確定した判断。各行は「採用案＋一行根拠」。`L/W/D/I/C` は関係する不変条件。

| # | 判断項目 | 採用 | 根拠（一行） |
|---|---|---|---|
| 1 | undo/fork の seed | **undo=read-only fold / fork=`Genesis::Lineage`（ポインタ、snapshot 無し）** | 親[..cutoff]++子の縫合は shell の組み立て。fold は純粋のまま。todo projection が無償で復元（L/D） |
| 2 | RequestPort の correlation_id | **`decide` が `H(cmd_id, logical_port_id)` で決定論導出** | RequestPort は Generating（open 集合空）から開くので command-supplied は decide が重複検出できない。core は既に id を決定論導出する（D） |
| 3 | Command codec | **encode/digest のみ（decode 無し）** | Command は replay 対象でない（復旧は commit 済み Event を fold）。decode は偽造注入面を増やす |
| 4 | `Migrated` の責任者分離 | **`PortResult.outcome`=`ResponderTerminalKind`（Migrated 不可）/ `Migrated` は handoff の decide のみ mint** | responder の Migrated 偽装を**型で**不可能化（C を by-construction） |
| 5 | Cancel バッチ順序 | **`[PortCancelled×N, then Cancelled]` / `cascade_targets` を Event に同梱 / fold_checked は `{Idle,Generating,Completed}→Cancelled`** | derive_effects は追記バッチのみ参照。cascade 対象は Event が運ぶ。port 先閉じで既存検証を通す（C/D） |
| 6 | artifact 原子性 | **同一 writer transaction で blob INSERT＋ref Event append** | 1 Command=1 transaction の単一書き手に整合。dangling ref/orphan/GC 不要（I/L） |
| 7 | cross-Cell 配送 | **新 `IntentPayload::CellCommand`＋shell が子 Command へ変換＋子完了で親 PortResult を derive** | 直接 append しない＝各 Cell 単一書き手。4つ目の名詞不要（I/L） |
| 8 | epoch の単一源 | **`TurnId.epoch`（parent_turn 経由）が authoritative、独立 epoch フィールド削除** | epoch は turn identity の一部。二重化を解消（D/C）。`target_epoch` は検証 claim としてのみ |
| 9 | SeedState | **独立型・resting-only(Idle/Completed)・epoch は独立フィールド・upcaster 無し（greenfield）** | open port を seed しない（C）。fresh Idle に last_turn が無いので epoch 独立。構造は型付き、大コンテンツは ArtifactRef |
| 10 | Genesis 位置 | **`Genesis` は index0(seq=1) のみ合法、それ以外は ReplayError** | Cell の出自は先頭の不変事実。writer の空ログ保証と二重防御（L） |
| 11 | handoff（旧 Task16）分割 | **freeze は task15(Migrated)、本体は seed/forwarding/recovery の3分割** | 2 writer 跨ぎ・転送・復旧を独立検証可能に |
| 12 | Wave1 直列化 | **TurnId(複合)→ RequestPort → ArtifactRef の順（同一 codec ファイルを触るため直列 or tag 空間分割）** | message.rs codec の衝突回避。複合 TurnId を先に固める |
| 13 | reducer.rs | **影響ファイルに含めるが mutation-gate には**入れない** | AGENTS.md/`.cargo-mutants.toml` の不変モジュールは5つに明示限定。step() は variant 透過 |
| 14 | e2e_slice | **example を一時 DB 自動生成にし引数不要化** | zero-intervention・CI/並列安定 |
| 15 | variant bundle | **種別で条件付け（Event=フル / Command=encode+digest+gen / enum payload=codec+golden+blob拒否）** | Command に decode/evolve は存在しない。不可能な受入基準を作らない |
| ― | Genesis 統一（提案2） | **全 Cell の seq=1 を `Genesis{Root|Lineage|Snapshot}` に統一** | 出自を第一級の in-log 事実化。新規/fork/handoff を「生まれ方3種」に統一、#10 を一般化 |
| ― | 計算/組み立て分離（提案1） | **core=計算、shell=どの Event を fold に渡すか** | lineage/cross-cell/recovery/checkpoint を「shell の組み立て戦略」に還元（中心原理 §2.1） |
| ― | snapshot=artifact 化（提案3） | **snapshot 構造は型付きインライン＋大コンテンツは ArtifactRef** | snapshot と artifact 機構を一本化、肥大防止（§7） |
| ― | checkpoint（提案4） | **shell が定期 `Snapshot` で replay 起点を近傍化** | lineage 方針の唯一の弱点（深鎖 replay コスト）を core 不変のまま解消（§8.2） |

---

## 付録: 本書の使い方（実装計画を作る人へ）

1. `CONCEPT.md`（抽象モデル・なぜ）と本書（具体形・どう）を読む。`AGENTS.md`（ビルド/制約）も。
2. §3 の型語彙を最終形として、§12 の判断を所与として、§10 の検証ゲートを Definition of Done として
   計画を立てる。
3. 依存順の目安（§12 #11/#12）: 複合 `TurnId` → ターンライフサイクル（`CompleteTurn`含む）→
   `RequestPort`→`PortOpened`（payload・state 刻印）→ `ArtifactRef` → `Genesis`/lineage → cross-Cell →
   cancel → `User` responder → handoff（seed/forwarding/recovery）→ stateful-tool(todo) witness。
4. 不変モジュール（§10.1）に触る各タスクで §10.2 のリリースゲートを**タスクごとに**通す。
5. 非目標（§11）を計画に引き込まない。
