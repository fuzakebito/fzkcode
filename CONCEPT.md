# 壊れにくいコーディングエージェント基盤：核の仕様

## 目的と思想

LLM コーディングエージェント（計画・実行・レビュー・調査、サブエージェント、ユーザーへの質問、ツール実行、長時間タスク、文脈圧縮など）を支える基盤を設計する。

狙いは**「注意して実装すれば壊れない」ではなく、「間違った状態更新が書けない」基盤**を作ること。二重応答・更新されないUI・孤立したツール結果・古いイベントによる誤再開といった破綻を、努力ではなく構造で封じる。

そのために、すべて（エージェント間通信・ユーザー対話・ツール呼び出し・子タスク・承認・タイマー・再試行・文脈圧縮）を**少数の同じ部品の合成**として表現する。非決定的な世界（LLM・外部IO）と、決定的な状態遷移を分離する。

---

## 核の概念

核は **名詞3つ + 純関数2つ**。これがすべて。

### 名詞

- **Event** — 確定した事実。不変。Cell ごとに append-only かつ全順序。唯一の真実。
- **Cell** — 単一書き込みの Event ストリーム。状態を保持せず、Event の畳み込みで状態を得る。identity を持つ。
- **Message** — 宛先・相関ID・冪等鍵・payload を持つ封筒。向きの違いだけで2形:
  - **inbound = Command**（状態変更の唯一の入力）
  - **outbound = Intent**（外界・他Cellへの依頼。結果は相関Commandで返る）

### 純関数

- **decide(state, command) → Event[] | Reject** — 状態変更の唯一の門。**Intent は返さない**（Event か Reject のみ）。
- **fold(events) → X** — 射影一般。以下はすべて fold の実例であり、独立した primitive ではない。
  - **evolve(state, event) → state** — 状態射影。
  - **derive_effects(committed Event) → Intent[]** — outbound Message の射影。入力は **commit 済み Event のみ**。よって replay で同一 Intent を再生成でき、副作用と状態遷移が同一トランザクションで二重に書かれる経路（dual-write）が構造上存在しない。
  - open 相関 / routing も fold の実例。

> 補足: `decide` は「提案（Event 発行）」、`derive_effects` は「commit 後の投影」。両者を分離することで「提案」と「副作用」の混在を構造的に排除する。outbox は `derive_effects` の結果の cache/projection であり canonical ではない。

---

## 不変条件

核が守る独立した条件は5つ。

1. **L** — 各 Cell の log は単一書き込み・append-only・全順序・不変。状態は `fold(events)` のみで得る。
2. **W** — Event は `decide` の出力としてのみ生成される。
3. **D** — 状態と全射影は Event 上の決定的な全域 fold（同じ log から同じ結果）。
4. **I** — Message 配送は at-least-once、冪等鍵ごとに作用は一度きり。
5. **C** — 各相関はちょうど一度だけ terminal 化し、terminal は最終。terminal を閉じられるのは許可された応答者のみ。

---

## 派生概念（独立した primitive ではない）

以下はすべて核から導かれる。新しい概念ではない。

- **State** = `fold(events)`
- **Projection / 読み取りモデル** = `fold(events)`
- **Port（未完了相互作用）** = まだ terminal していない相関 = `fold` 上の open correlation
- **Intent / Effect / SendTo** = outbound Message（同一物。宛先が外界か他Cellかの差のみ）
- **Subagent** = child Cell
- **Session** = Cell（および handoff による Cell 連鎖）
- **Agent 種別（primary/sub/specialist, planner/executor/reviewer）** = Cell の Policy（seed/payload の差）
- **Question / Tool / Timer / Child / Approval** = 「Intent を出して相関 Command を待つ」同一形（宛先と payload の差のみ）
- **Mailbox / Task list** = 状態がリストの Cell
- **Team** = 複数 Cell が共有 Cell（mailbox/task list）へ Message する構成
- **Handoff / Compaction**（下記）

---

## Cell の状態機械

State は直和型：

```
Idle | Generating{turn} | AwaitingPorts{set} | Compacting | Completed | Failed | Cancelled
```

- 1 つの親ターンに対する assistant 確定出力は最大1。
- in-flight のモデルターンは最大1。
- ターンは await-set（待っている相関の集合）が満たされるまで前進しない。
- 無効な遷移は「同じ状態を返す no-op / 拒否 Event」になる（部分更新は起きない）。

---

## 機能の定義（核による表現）

- **多段オーケストレーション** = Cell の木。親子通信は outbound Message が相手 Cell の log に Command として着地。
- **実行中の発見の再議論** = 宛先（planner/lead/user）への Port を開いて待つ。質問・ツール待ちと同一形。
- **background / parallel** = 複数の open 相関を同時に持つ。
- **recovery / retry** = 同一冪等鍵での Intent 再送、および TimedOut Command による再 decide。
- **拡張（新ツール/モデル/skill/MCP/agent）** = 新しい宛先・payload・実行器の追加のみ。核の概念は増えない。

---

## Handoff（= 文脈圧縮）

文脈圧縮は核の特別操作ではない。**新 Cell への handoff** として定義される。

- 旧 Cell の log は不変・replayable のまま残す（破棄しない）。
- 要約は新 Cell の content-addressed な不変の初手 Event（seed）になる。
- 旧 Cell は cutoff 時点で凍結（追記不可）。
- seed は `親Cell-id + cutoff revision + log digest + summary hash + summarizer version` を含む。
- mid-task handoff（未完了相互作用がある状態での圧縮）の表現:
  - 相互作用の identity を二層化する。
    - **logical port id** — handoff を跨いで安定。
    - **physical port instance** — `(cell, epoch)` 束縛。terminal はここで一度きり。
  - handoff 時、旧 physical instance を terminal `Migrated(new_instance)` で閉じ、新 Cell 下に同一 logical id の新 instance を再確立する。
  - 遅延結果は logical id → current head へ配送される。
- UI 上の「同一セッション」は複数 Cell を縫合した projection。
- handoff の連鎖は木でなくリスト（1 Cell の後継は1つ）。

---

## 実行基盤（単一マシン）

- **プロセス**: 単一プロセスが全 Cell をホストする。専用 writer スレッド1本。単一インスタンスロック（flock）で二重起動を禁止。
- **ストレージ**: 単一の共有 SQLite（WAL モード）。`cell_id` で論理シャード。
- **テーブル**:
  - `event_log(cell_id, seq, payload)` 主キー `(cell_id, seq)`
  - `inbox(cmd_id, cell_id, payload, status)` 主キー `cmd_id`
  - `outbox(intent_id, status, ...)` 主キー `intent_id`
  - `snapshot(cell_id, seq, state)`（任意）
- **書き込み**: writer スレッドが command queue を直列処理。1 command = 1 トランザクション。Event append + command 消費記録 + Intent enqueue を同一トランザクションで原子的に行う。
- **dispatch**: durable log に裏打ちされた in-memory dispatch（cell_id → mailbox）。
- **存在しない**: lease / fencing token / placement / pub-sub / polling。単一所有プロセスのため不要。
- **復旧**: 起動時に WAL 自動復旧 → log を Cell ごとに fold で再構築 → outbox の未配送 Intent を再駆動。

---

## 保証の二層（by construction / by contract）

破綻防止は2層に分かれる。核の不変条件だけで構造的に閉じるもの（by construction）と、外部 executor / responder / projection 契約が守られて初めて閉じるもの（by contract）を区別する。「不可能」と言えるのは前者のみ。

### 核内で構造的に閉じる（by construction）— 単一 writer + 不変条件で機械的に保証

- 重複 assistant ターン / 同一親の兄弟ターン（1親ターンに確定出力最大1）
- in-flight モデルターンの二重化
- Intent の dual-write（Intent は committed Event の投影にしか経路がない）
- 相関の二重 terminal / terminal 後の Command
- lost update / 順序逆転（writer 1本 + append-only log）
- 古いイベントによる誤再開（epoch 不一致 wake は決定論的に拒否）
- handoff の `Migrated` terminal 性（epoch 比較で旧 port の遅延結果を破棄）
- 未回答の相関があるのに依存ターンが進むこと（await 条件）
- UI 状態が core 状態を上書きすること（UI は projection のみ、入力は Command 経由）

### 契約が守られれば防げる（by contract）— 境界越えは「不可能」と言わない

- 外部副作用の exactly-once は **原理的に不可能**。core は at-least-once + 冪等鍵までしか保証せず、二重適用の抑止は executor が冪等鍵を尊重する契約に依存する。
- 物理キャンセル（外部実行の停止）は executor の best-effort。
- synthetic メッセージと本物のユーザー回答の区別: core は `allowed_responder` 不一致の Command を拒否できるが、応答者 identity の真正性は境界 adapter の認証に依存する。
- 縫合 session projection の stale 判定: reader が revision を照合する契約に依存する。

---

## 拡張モデル（core と外側）

- Core は Event / Cell / Message / decide / fold のみ。それ以外はすべて core の外側の部品である。
- **Shell も UI も特権的な中心ではなく、外側の部品の一種**。
  - Shell = Event append / Command routing / Intent execution / projection materialize / retry を担う adapter 群。
  - UI = Projection を読み、user action を Command に変換する adapter。source of truth ではない。
- 外側の部品は3種に分類される。
  - **Impure executor**（外部IOを行う。任意言語）— LLM provider、tool runner、MCP、shell、browser、外部API、vector DB。
  - **Pure policy**（状態判断に関わる。deterministic・versioned・IO/clock/random なし・replay 互換）— model routing、権限/承認、planner policy。
  - **Cell kind**（新しい subsystem。`decide` / `fold` を持つ）— planner、reviewer、memory、mailbox、task-list、model router、handoff summarizer、sandbox、team coordinator。
- 拡張できるのは tool に限らない。model provider / model router / context compiler / memory / planner / reviewer / scheduler / guardrail / handoff engine / projection / subagent runtime / UI まで、すべて同じ envelope（Message / Event / Intent）で接続する。
- 部品は必須と任意に分かれる。
  - **必須 adapter**: persistence appender、command router、intent runner、idempotency ledger。
  - **任意 adapter**: UI、LLM provider、tool runner、MCP、model router、memory、planner、reviewer、その他。
- すべての外側の部品が守る規約:
  - 結果は Command として返す（失敗も結果）。
  - Intent は冪等鍵を持ち、再実行に耐える。
  - Projection を読んでよい。
  - Event log を直接 mutate しない。state を直接書かない。
  - terminal 済み相関を再度閉じない。
  - replay 不能な判断（clock / random / IO）を core に混ぜない。
- 言語非依存。外側の部品は serialized な Message / Event envelope だけで core と接続する。

---

## 核の全体（1枚）

```
Core = {
  Types:      CellId, Event, Message(Command | Intent)
  Functions:  decide(state, command) -> Event[] | Reject
              fold(events) -> X
  Invariants: L (single-writer ordered log)
              W (events only from decide)
              D (deterministic fold)
              I (idempotent delivery)
              C (correlation terminal-once, by allowed responder)
  Derived:    State, Projection, Port, Intent, Subagent,
              Session, Policy, Handoff, Timer, Tool, Question,
              Mailbox, TaskList
}
```

---

## 補足の不変条件（明示）

- Event / Message は schema version を持つ。旧 Event は upcaster で読む。
- LLM 応答は parse 前の raw response を Event / artifact として確定してから解釈する。
- UI / projection 由来の Command は `observed_revision` または `target_epoch` を持つ。古い projection 由来は reject する。
- Handoff では `Migrated` terminal と `logical_id → current_head` 更新を同一 commit で行う。
- Handoff 後も旧 Cell の log は audit 用に保持する（削除すると audit 能力を失う）。

> 以下の精緻化は新しい名詞を導入しない。すべて Event の variant、`decide` の値域の形、payload のフィールド、projection の述語、または core 外 executor の契約に還元される。核の名詞は Event / Cell / Message の3つのまま。

### Port の payload

`PortOpened` Event の payload に持たせる（Event variant の shape であり、新概念ではない）:

```
PortOpened {
  correlation_id, logical_port_id, allowed_responder,
  response_schema, timeout_policy, parent_turn, epoch, idempotency_key
}
```

- 不変条件 C の「許可された応答者のみ」を具体化する。誰が terminal を閉じてよいかは `allowed_responder` で決まる。

### 受理結果の4分類

`decide` への入力に対する結果を意味論で分ける:

- **Reject** — 受理しない。Event を出さない（`decide` の非 commit 出力）。
- **no-op** — 受理するが状態を変えない（空の `Event[]`）。
- **Duplicate** — 同一 `cmd_id` の冪等再送。inbox dedup で既存結果を返す。
- **RejectedEvent**（任意） — 「拒否した事実」を監査用に残したい場合の commit Event variant。

### Handoff の競合規則

- epoch は単調増加。旧 physical port への遅延結果は epoch 比較で破棄する。
- `Migrated` terminal と `logical_id → current_head` 更新は同一 commit（前掲）。
- freeze（cutoff）後の旧 Cell への Command は Reject する。
- summarizer 失敗時は新 Cell 未生成のまま roll-back（旧 Cell はそのまま）。

### Projection の revision

- 単一 Cell 内: scalar revision（seq）で stale 判定。
- 縫合 session（複数 Cell）: 単一共有 SQLite のグローバル書込順序（global offset）を単一の順序として使う。一般化が要る場合のみ per-Cell の vector revision にする。stale 判定は reader 契約（by contract）。

### Snapshot / upcaster / replay 規律

- snapshot は canonical state ではない。`(cell_id, seq, schema_version, fold_version, digest)` を持つ。
- 復元時に digest を検証する。`fold_version` が不一致の snapshot は読まない。
- upcaster は deterministic / versioned / total。`decide` / `fold` 自体も version を持つ（Event schema だけでなく fold の意味が変われば replay 結果が変わるため）。

### Cancel の二種

- **logical cancel** — `CancelRequested` Command → 相関を terminal 化し以後の結果を拒否（core、Event）。
- **physical cancel** — 外部実行器への停止要求（core 外、best-effort の Intent）。
- physical cancel 後に届いた late result は logical terminal により決定論的に無視される。

### Await 条件の一般化

- ターンの前進条件は相関集合上の述語。`All | Any | Quorum(n) | Race | Deadline` を表現できる（Port projection の述語であり、新 primitive ではない）。
- `Deadline` は Timer Event 駆動。

---

## 実装方針（非規範）

この章は核の仕様ではない。単一マシンで最小実装する場合の推奨。

### 言語

- Core と Shell の最小実装は **Rust** を推奨する。
- Event / Message / State を enum・struct で表現し、無効状態を exhaustive match で表現不能に近づける。
- `decide` / `fold` は純関数として実装する。
- UI、MCP、外部ツール、LLM SDK は任意言語でよい。core とは versioned Message / Event envelope だけで接続する。

### 構成

- 1プロセスが全 Cell をホストする。
- SQLite 単一ファイル、WAL モード。
- 書き込みは専用 writer スレッド1本に集約する。
- 1 Command = 1 transaction。transaction 内で Command 冪等消費・Event append・Intent enqueue を原子的に行う。
- active Cell はメモリ保持、idle Cell は snapshot + replay で復元する。
- local Intent は in-process queue へ戻す。external Intent は outbox runner が冪等鍵付きで実行する。
- 復旧時は Event log を fold し、未完了 Intent を冪等鍵で再駆動する。
