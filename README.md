# concrnt-atproto-bridge

concrnt (v2) と Bluesky / atproto を双方向に接続するブリッジです。
[activitypub ブリッジ](https://github.com/concrnt/activitypub) と同じ位置づけの
サービスモジュールとして動作します。

## 仕組み

- **concrnt → Bluesky**: ブリッジが「読み取り専用PDS」として振る舞います(公式 Bluesky アプリは
  アプリパスワードでここにログインして DM を使えますが、repo への書き込みはできません。
  後述「公式 Bluesky アプリでログイン」参照)。
  ブリッジ有効化した concrnt アカウントごとに did:plc と atproto repo (MST) を
  管理し、`com.atproto.sync.*` XRPC と `subscribeRepos` firehose を提供して
  relay (bsky.network) にクロールさせ、appview に投稿を取り込ませます。
- **Bluesky → concrnt**: Jetstream を購読し、フォロー中ユーザーの投稿・
  リポストと、ブリッジ済みアカウント宛のリプライ・引用・いいねを concrnt に
  取り込みます。投稿本文はコピーせず、軽量参照スキーマ
  `atproto/record.json` (`{atUri, cid}`) として配送し、表示時にクライアントが
  ブリッジの `resolve` API で解決します(ap/note.json が `{actorURL, noteURL}` だけを
  持つのと同じ方式)。作者 DID は at-uri の authority 部なので持たず、プロフィールの
  スナップショット(profileOverride)も record には入れません。profileOverride を
  付けるのは ActivityPub ブリッジと同じく、ネイティブスキーマの association
  (`a/like` `a/reply` `a/reroute`)と `m/reroute` だけです。
  フォロー中ユーザーの投稿の配送先は各ユーザーの inbox タイムライン
  `cckv://<ccid>/atproto.concrnt.world/inbox`(アプリ側がユーザー署名で作成、
  サービスアカウントに allow-writers)で、**inbox 未作成のユーザーは配送先から
  外します**(配送しても policy deny で本体の DLQ に落ちるだけのため)。存在は
  起動時に1回取得し、以後は Redis イベントで追従します。
  ブリッジ済みアカウント宛の通知(リプライ・引用・リポスト・いいね・フォロー)は
  ActivityPub ブリッジと同じく **association だけ**を相手の notify タイムライン
  (`cckv://<ccid>/concrnt.world/profiles/main/notify-timeline`)へ配送します。
  本体 record(`atproto/record.json` / `m/reroute.json`)はサービス名前空間に置き、
  配送先はフォロワーの inbox のみ(フォロワーがいなければ配送なし)です。
  notify タイムラインは restrict-readers なので、そこへ record を配送すると
  仮想親としてポリシーを継承し本人以外(他フォロワーの inbox・匿名パーマリンク)
  から読めなくなるためです。association は associate 先(本人の投稿・プロフィール)を
  根に評価されるのでこの問題がありません。

  | Bluesky 側の操作 | notify タイムラインへの association | associate 先 |
  |---|---|---|
  | ブリッジ投稿へのリプライ(`reply.parent` のみ) | `a/reply.json`(`targetURI`=本体 record) | 元投稿 |
  | ブリッジ投稿の引用(`embed.record`) | `a/reroute.json`(`targetURI`=本体 record) | 元投稿 |
  | ブリッジ投稿のリポスト | `a/reroute.json`(`targetURI`=reroute record) | 元投稿 |
  | ブリッジ投稿へのいいね | `a/like.json` | 元投稿 |
  | ブリッジアカウントのフォロー | `atproto/follow-notify.json`(`{did}` のみ。表示はクライアントが `resolve` で解決) | `profiles/main` |

  いずれもブリッジが export した投稿(`at_uri_map` の `outbound-post`)宛てのものだけを
  通知し、スレッドの root やブリッジ管理外の投稿宛ては通知しません。association の
  ccfs は `at_uri_map` に `inbound-reply` / `inbound-reroute` / `inbound-follow` として
  控え、Bluesky 側の削除(アンフォロー含む)で association も削除します。
  **`at_uri_map` の主キーは `(at_uri, ref_type)` です**(1 投稿がリプライと引用を兼ねうる
  ため)。`at_uri` 単独主キーだった既存 DB は AutoMigrate では変わらないので、手動で
  `ALTER TABLE at_uri_map DROP CONSTRAINT at_uri_map_pkey, ADD PRIMARY KEY (at_uri, ref_type);`
  を実行してください。旧方式で notify タイムラインに配送済みの record
  (`atproto/follow-notify.json` record、`atproto.concrnt.world/follow-notify/` 配下)は
  自動では掃除しません。

## 対応マッピング

| concrnt | Bluesky |
|---|---|
| m/markdown, gfm, plaintext | `app.bsky.feed.post`(plaintext化 + link/tag facets) |
| m/media.json(画像) | post + `embed.images`(≦4枚、事前取り込みblob。ffmpeg で JPEG(透過元は PNG)へ再エンコード: EXIF/GPS 除去・向き補正・長辺 2000px・1,000,000 bytes 以下。HEIC/AVIF 等も受け付け・aspectRatio 付き) |
| m/media.json(動画) | post + `embed.video`(mp4 1本・≦100MB、事前取り込みblob。動画があれば画像は落とす) |
| m/reply.json | post + `reply{root, parent}` |
| m/reroute.json(本文なし) | `app.bsky.feed.repost` |
| m/reroute.json(本文あり) | post + `embed.record`(引用) |
| a/like.json, a/reaction.json | `app.bsky.feed.like`(リアクションは縮退) |
| delete.json | レコード削除 |
| profiles/main | `app.bsky.actor.profile` |
| atproto/follow.json(新設) | `app.bsky.graph.follow` |

輸出した `app.bsky.feed.post` と `app.bsky.actor.profile` には、元の concrnt リソースを指す
`cckv` フィールド(ヒント付き URI `cckv://<ccid>@<domain>/<key>`)を載せます。Lexicon 外の
追加フィールドで、concrnt 以外の atproto 実装も含め、受け取った側がこのレコードと concrnt 上の
元の投稿・プロフィールを同じものとして扱うための目印です。プロフィールは
`cckv://<ccid>@<domain>/concrnt.world/profiles/main` を指します。

300グラフェン超過時は切り詰めて `…` を付け、元投稿へのリンクを
`embed.external` に載せます。

## アカウント登録(持ち込みドメイン + 2段階検証)

ハンドルはサーバーが発番せず、ユーザーが**自分で管理するドメイン**を持ち込みます。
DID発行前にDNSレコードは書けないため、登録は2段階です:

1. `POST /atproto/api/setup {handle: "alice.example.com"}` → DID を発行し、
   その DID が `at://alice.example.com` を alsoKnownAs として主張する
   `status: pending` のアカウントを作ります。この時点では repo 初期化・
   firehose イベント・relay クロールは**行いません**。レスポンスに設定すべき
   レコードが入ります:
   - DNS TXT: `_atproto.alice.example.com` = `did=<発行されたDID>`(推奨)
   - または HTTPS: ユーザー自身のWebサーバーで
     `https://alice.example.com/.well-known/atproto-did` が DID を plain text で
     返すようにする(ブリッジ側の関与はありません)
   ドメインを間違えた場合は、pending のうちに別の handle で `setup` を再 POST
   すると同じ DID のまま差し替わります(PLC に alsoKnownAs を更新する op を
   出すだけで、DID も DNS TXT の値も変わりません)。
2. ユーザーが上記いずれかを設定 → `POST /atproto/api/verify` → ハンドルが
   その DID に解決できることを確認し、成功時にアカウントを active 化
   (repo 初期化 → #identity → #account → プロフィール同期 → requestCrawl)。

PDS の serviceEndpoint は concrnt サーバーの FQDN(= ゲートウェイの公開オリジン)で、
専用ドメインもワイルドカード DNS/TLS も不要です。

## フォロー

concrnt ユーザーが Bluesky ユーザーをフォローする操作は、ユーザー自身の
cckv 空間への follow document commit が真実です:

```
key:    cckv://<ccid>/atproto.concrnt.world/follows/<hash(did)>
schema: https://schema.concrnt.world/atproto/follow.json
value:  {"did": "did:plc:..."}
```

キー末尾は ActivityPub ブリッジの follows キーと同じ CDID ハッシュ
(`CDID.newFromStringX(did)`)です。ブリッジはキーをパースせず value の did を
読むため、キー形状には依存しません。

ブリッジは Redis イベントでこれを検知し、ユーザーのブリッジ repo に
`app.bsky.graph.follow` を書き込みます(相手にフォロー通知が届きます)。
document の削除がアンフォローです。加えて起動時と定期リロードで cckv 空間を
prefix クエリして repo と突合するため、ブリッジ停止中の
フォロー/アンフォローも復元されます(クエリは匿名アクセスなので、読み取り
ポリシーで保護されたレコードは対象外です)。handle→DID の解決は
`GET /atproto/api/resolve?uri=<handle>` を使ってください。

## ユーザー設定

ActivityPub ブリッジと同様、ユーザーごとの設定はユーザー自身の cckv 空間の
settings record が真実です(クライアントが commit し、ブリッジは読むだけ):

```
key:    cckv://<ccid>/atproto.concrnt.world/settings
schema: https://schema.concrnt.world/atproto/settings.json
value:  {"listenTimelines": ["cckv://..."], "enabled": true}
```

- `listenTimelines`: Bluesky へ転送する投稿の転送元タイムライン。空または
  レコード未作成ならホームタイムライン
  (`cckv://<ccid>/concrnt.world/profiles/main/home-timeline`)のみ。
- `enabled`: ブリッジの一時停止フラグ。省略・レコード未作成は有効扱い。
  `at_entities.enabled` はこの値のキャッシュで、daemon が追従更新します。

## デプロイ

### 必要なもの

- Postgres(ブリッジ専用DB)
- concrnt core と**同一の** Redis(イベント購読)
- 永続ボリューム(`dataDir`: carstore / blobs / firehoseイベントログ)
  - blobs はキャッシュ扱い。ファイルを失っても取り込み元 URL(`at_blobs.src_url`)から
    再取得して復元します(元コンテンツが不変である前提。ハッシュ不一致なら配信しません)
  - ただしトランスコード済み動画・再エンコード済み画像は ffmpeg の出力そのものが blob なので、
    ffmpeg を更新した後にファイルを失うと再生成結果のハッシュが合わず復元できないことがあります
- ffmpeg / ffprobe(任意)。Bluesky の動画 blob は H.264/AAC の mp4 限定なので、
  それ以外の動画(webm / mov / HEVC mp4 等)はブリッジが ffmpeg で変換してから保存します。
  画像も全て ffmpeg で再エンコードします(JPEG、透過元は PNG。EXIF/GPS 除去・向き補正・
  長辺 `imageMaxDimension`(既定 2000px)・`imageMaxBytes`(既定 1,000,000 bytes)以下になるまで
  品質→寸法の順に段階圧縮。HEIC/AVIF 等 ffmpeg が読める形式は全て受け付け。アニメ GIF は
  上限以下なら無加工、超えたら先頭フレームを JPEG 化)。公式クライアントは上限超えの画像を含む
  投稿をフィードから黙って落とすため、この上限は必ず守る必要があります。
  Docker イメージには静的ビルドを同梱済み。バイナリ直実行の場合は PATH に置くか
  `atproto.media.ffmpegPath` / `ffprobePath` で指定してください。無い場合は
  mp4 と jpeg/png/webp/gif/avif のみ受け付け(`imageMaxBytes` 超えの画像は落とす・他は無検査)で動きます
- **専用ドメインは不要**。全経路(公開 PDS `/xrpc` 含む)を concrnt ゲートウェイ
  経由でプロキシします。PDS の serviceEndpoint は concrnt サーバーの FQDN
  そのものになるため、ワイルドカード DNS/TLS も要りません。

### 単一リスナー(すべてゲートウェイ経由)

ブリッジは 1 ポート(既定 8010)で `/cc-info`・`/atproto/api/*`・`/xrpc/*`・
firehose をすべて配信します。**このポートは直接公開せず**、必ず concrnt
ゲートウェイ経由でアクセスさせてください(管理 API はゲートウェイが付与する
cc-requester ヘッダを信頼するため)。handle 解決はユーザーのドメイン側で
完結するため、ブリッジは `/.well-known/atproto-did` を配信しません。

### concrnt core への登録

管理 API(認証あり)と公開 PDS 面(認証なし)は `noAuth` が異なるため、
サービスエントリを 2 つに分けます(同じ host:port を指す):

```yaml
services:
  - name: world.concrnt.atproto
    host: atproto-bridge
    port: 8010
    paths: ["/atproto"]
    preservePath: true
  - name: world.concrnt.atproto.pds
    host: atproto-bridge
    port: 8010
    paths: ["/xrpc"]
    preservePath: true
    noAuth: true
```

> **前提**: concrnt 本体 v1.10.23 以降(ゲートウェイのプロキシが
> `cc-requester` / `cc-requester-tag` ヘッダを常に削除してから付け直す版。
> 未認証パス経由でのヘッダ偽装防止)。go.mod の pin はこれより新しい版です。
>
> **relay への周知**: relay も appview もアカウントを firehose イベントからしか学習せず、
> 新規購読した relay は現在位置から読み始めて過去分をバックフィルしません。そのため
> verify では先に requestCrawl してから activation イベントを流し、さらに cursor 無しで
> 接続してきた購読者(= relay の初回接続)には active な全アカウントの `#identity`/`#account`
> を再送します(1分に1回まで)。手動のやり直しは `POST /atproto/api/announce` です。
>
> **ハンドルの変更**: active なアカウントは `POST /atproto/api/change-handle`
> (`{"handle":"new.example.com"}`)で同じ DID のまま別ドメインへ移せます。新ドメインの
> `_atproto` TXT / well-known が現在の DID に解決できることを先に検証し、通れば PLC の
> alsoKnownAs を更新して `#identity` を流します(リポジトリ・鍵は不変)。pending 中は
> `setup` を別ハンドルで再 POST してください。
>
> **firehose(WebSocket)**は concrnt ゲートウェイの ReverseProxy を通ります。
> Go の ReverseProxy は Upgrade を透過しますが、本体は WS プロキシの実績が
> ないため、デプロイ時に `wss://<concrnt>/xrpc/com.atproto.sync.subscribeRepos`
> の疎通を必ず確認してください。

### 設定

`config.example.yaml` をコピーして編集し、`CONFIG_PATH` で指定します
(既定 `/app/config.yaml`)。マイグレーションは起動時に自動実行されます。

`CONFIG_PATH` にディレクトリを指定すると、その中のファイルを名前順に読んで
深いマージします(後のファイルが同名キーだけを上書き)。Kubernetes で
ConfigMap(`config.yaml`)と Secret(`secret.yaml`: `concrnt.privateKey`・
`atproto.masterRotationKey`・`atproto.keyEncryptionKey` だけ)を projected
volume で同じディレクトリに重ねる想定です(concrnt 本体・ActivityPub ブリッジと
同じ方式)。Helm チャートは [concrnt/helmcharts](https://github.com/concrnt/helmcharts)
の `concrnt2` チャートの `atproto:` ブロックで有効化します。

### 運用エンドポイント(ゲートウェイ非経由)

同じポートで `GET /health`(liveness、`{"status":"ok"}`)と `GET /metrics`
(Prometheus: Go/process 標準系列+concrnt クライアントの peer リクエスト系列)
を配信します。ゲートウェイは `/atproto` と `/xrpc` しか転送しないため公開
オリジンには出ず、PodMonitor 等からブリッジのポートを直接 scrape してください
(ActivityPub ブリッジと同じ運用)。

## 管理API(concrnt ゲートウェイ経由)

| エンドポイント | 説明 |
|---|---|
| `POST /atproto/api/setup {handle}` | 登録1段階目: 持ち込みドメインで did:plc 発番、status=pending。検証手順を返す。pending 中に別の handle で再 POST すると同じ DID のまま差し替え(PLC update op)。active 後は 409 |
| `POST /atproto/api/verify` | 登録2段階目: handle の DNS/well-known 検証成功で active 化(relay へ requestCrawl → repo 初期化) |
| `POST /atproto/api/announce` | 自分の `#identity`/`#account` を firehose に再送し、requestCrawl と concrnt プロフィールの repo への同期(新しい #commit)もやり直す。appview が `handle.invalid` を表示している(DNS 反映前に検証された)時、relay が activation を取りこぼした時、プロフィールが Bluesky 側に反映されない時に使う |
| `GET /atproto/api/info` | ブリッジ情報 + 自分のエンティティ状態 + `login:{service,identifier}`(公式アプリのログイン画面に入れる値) |
| `GET /atproto/api/following` | フォロー中の Bluesky アカウント一覧 |
| `GET /atproto/api/resolve-actor?target=` | deprecated。`resolve` に handle/DID を渡すのと同じ |
| `GET /atproto/api/resolve?uri=` | atproto 側のリソースを表示用に解決する。投稿の at-uri → appview の post view(atproto/record.json 表示用)。handle / DID / `at://<handle または DID>` → プロフィールプレビュー。concrnt から輸出されたもの(どのブリッジ由来でも)は、投稿なら `record.cckv`、プロフィールなら `cckv` が元の cckv URI。このブリッジが輸出したものは cckv URI(ヒント付きでも可)でも引ける: 投稿の URI → 輸出先の post view(`uri` が at-uri)、`cckv://<ccid>/concrnt.world/profiles/main` → 輸出先のプロフィール(`did` が DID)。このブリッジが輸出した投稿に付く `concrntURI` は deprecated |
| `GET /atproto/api/author-feed?actor=&limit=&cursor=` | handle/DID の投稿一覧(appview の `getAuthorFeed`、リプライ・リポスト込み)。各 `feed[].post` は resolve と同じ post view、リポストは `reason` 付き。`cursor` は appview のものをそのまま返すので次ページ取得にそのまま渡す |
| `POST /atproto/api/import {uri}` | at-uri の投稿をオンデマンドで concrnt レコード(`atproto/record.json`)として実体化し `{key}` を返す(要認証。ActivityPub ブリッジの `/ap/api/import` と同じ位置づけ)。配送先の無い投稿(ブリッジ済みユーザーの誰もフォローしていない作者の投稿)をクライアントの詳細ビューで開いたとき、リプライ・リアクションをぶら下げる先の record を作るために使う。キーは通常の inbox キー(`atproto.concrnt.world/inbox/<hash(at-uri)>`)で、どのタイムラインにも配送しない。既にミラー済みならそのキーを返すだけ(配送済み record を distributes 無しで上書きしない)。本体の backdate 窓(7日)より古い投稿も取り込めるよう、commit ではなく repository import(`POST /api/v2/repository`、サービス master 鍵の JWT)で書き込む。取り込んだ投稿は `at_remote_posts` と削除用インデックスにも載るので、以後のリプライの root 解決と firehose 上の削除追従は配送経由の投稿と同じ |
| `GET /atproto/api/app-passwords` | 公式 Bluesky アプリ用アプリパスワードの一覧(`{appPasswords:[{id,name,createdAt,lastUsedAt}]}`。秘密は含まない) |
| `POST /atproto/api/app-passwords {name}` | アプリパスワード発行。`password`(平文、この応答限り)と `login:{service,identifier}` を返す。同名は 409、上限 20 個 |
| `DELETE /atproto/api/app-passwords/{id}` | 失効(id か name)。そのパスワードで開いたセッションも全部消える |

## 公式 Bluesky アプリでログイン(DM 用)

DM(`chat.bsky.*`)は Bluesky 公式アプリからしか扱えないため、ブリッジは公式アプリ
(bsky.app / iOS / Android)が **ユーザーの PDS としてログインできる**最小限の面を
持ちます。repo は引き続き concrnt からしか書き込まれません(read-only)。

1. world-app の 設定 > 外部連携 > Bluesky で **アプリパスワード**を発行する
   (`POST /atproto/api/app-passwords {name}`。平文はこの応答にしか含まれない)。
2. 公式アプリのログイン画面で「ホスティングプロバイダ」に **concrnt サーバーの URL**
   (`https://<pdsHost>`、`/atproto/api/info` の `login.service`)、ユーザー名にハンドル、
   パスワードにアプリパスワードを入れる。

できること / できないこと:

| 公式アプリの操作 | 結果 |
|---|---|
| タイムライン・通知・プロフィール閲覧、ミュート、プッシュ登録など `app.bsky.*` | appview へプロキシ(サービス認証 JWT 付き) |
| DM の閲覧・送信(`chat.bsky.*`) | chat サービスへプロキシ |
| DM 受信範囲の設定(`chat.bsky.actor.declaration`) | 唯一許可される repo 書き込み(firehose に流れ、appview/chat に伝わる) |
| アプリ環境設定(`app.bsky.actor.getPreferences/putPreferences`) | ブリッジ DB(`at_preferences`)に保存。repo 外 |
| 投稿・いいね・リポスト・フォロー・プロフィール編集・画像アップロード(DM の画像添付含む)・アカウント設定変更 | `403 ReadOnlyBridge`(アプリにはメッセージがトースト表示される) |

仕組み:

- `com.atproto.server.createSession / refreshSession / getSession / deleteSession`:
  HS256 の access(2 時間)/ refresh(90 日)JWT。署名鍵は `atproto.sessionSecret`、
  未設定なら `keyEncryptionKey` から HKDF で導出。refresh 系列は `at_sessions` に控え、
  アプリパスワードの失効(`DELETE /atproto/api/app-passwords/{id}`)でそのセッションも全部消える。
  access 期限切れは `400 ExpiredToken`(公式アプリはこれでだけ refresh する。401 はログアウト扱い)。
- 認証済みで `atproto-proxy: <did>#<service>` ヘッダ付き、またはヘッダ無しの `app.bsky.*` /
  `chat.bsky.*` は、その DID ドキュメントの service endpoint へ転送する
  (既定 `atproto.proxy.appviewDid` = `did:web:api.bsky.app`、`chatDid` = `did:web:api.bsky.chat`)。
  Authorization にはユーザーの repo 署名鍵で署名したサービス認証 JWT(`iss`=ユーザー DID、
  `aud`=サービス DID、`lxm`=メソッド、60 秒)を付ける。`atproto-accept-labelers` は転送し、
  `atproto-content-labelers` / `atproto-repo-rev` / `Retry-After` を返す。body は 1 MiB まで。
  route も転送先も無いメソッドは `404 MethodNotImplemented`。
- `com.atproto.repo.getRecord / listRecords / describeRepo`(公開)、
  `com.atproto.server.getServiceAuth`、`com.atproto.identity.resolveHandle`(ブリッジ済みハンドルは
  ローカル、それ以外は appview へ)、`listAppPasswords`(閲覧のみ)。
- CORS は `atproto-proxy` / `atproto-accept-labelers` を許可し、上記応答ヘッダを expose する
  (bsky.app の Web 版はプリフライトで落ちるため)。

既知の制約:

- appview がその DID を知らない(relay 未クロール)とログイン直後の自分のプロフィールが取れない。
  `POST /atproto/api/announce` で再送する。
- サービス認証 JWT は 60 秒窓なので、ブリッジのサーバー時計を同期しておく。
- 2 要素認証・OAuth・パスワード変更は無い。資格情報はアプリパスワードだけ。

curl での確認(`H=https://<pdsHost>`):

```sh
curl -s $H/xrpc/com.atproto.server.createSession -H 'content-type: application/json' \
  -d '{"identifier":"alice.example.com","password":"xxxx-xxxx-xxxx-xxxx"}'   # → accessJwt/refreshJwt/didDoc
A="authorization: Bearer <accessJwt>"
curl -s $H/xrpc/com.atproto.server.getSession -H "$A"
curl -s $H/xrpc/app.bsky.actor.getPreferences -H "$A"
curl -s "$H/xrpc/app.bsky.actor.getProfile?actor=<did>" -H "$A" -H 'atproto-proxy: did:web:api.bsky.app#bsky_appview'
curl -s $H/xrpc/chat.bsky.convo.listConvos -H "$A" -H 'atproto-proxy: did:web:api.bsky.chat#bsky_chat'
curl -s $H/xrpc/com.atproto.repo.putRecord -H "$A" -H 'content-type: application/json' \
  -d '{"repo":"<did>","collection":"chat.bsky.actor.declaration","rkey":"self","record":{"allowIncoming":"all"}}'
curl -s $H/xrpc/com.atproto.repo.createRecord -H "$A" -H 'content-type: application/json' \
  -d '{"repo":"<did>","collection":"app.bsky.feed.post","record":{"text":"x"}}'   # → 403 ReadOnlyBridge
```

## 開発

```sh
go test ./...
docker compose up   # postgres + redis + bridge
```

`go.work` でローカルの `../concrnt` を参照しています(リポジトリ移動時は調整)。

セルフ検証には [goat](https://github.com/bluesky-social/goat) が便利です:

```sh
goat repo export --host http://localhost:8011 <did>
goat firehose --host ws://localhost:8011
```

## 注意事項・既知の制約

- Jetstream 経由の受信は署名検証なし・リプレイ窓限定です(長時間停止時の
  取りこぼしは許容)。将来 relay firehose 直結に差し替え可能な構造です。
- firehose のイベントには単調増加の `seq` を付けています(pebblepersist は seq を採番せず
  渡された値を保存するだけ)。relay は接続中に `seq` が前回以下のイベントを "got events out
  of order" として捨てるため、全部 `seq: 0` だと接続ごとに最初の 1 件しか届かず、cursor も
  進まない(毎回 cursor 無し接続になる)。
- `getRecord` の MST proof と `#sync` イベントは未実装です。`#commit` の `prevData`
  (sync v1.1)は付けています: bsky.network は strict 検証で、既知の repo に対する
  `prevData` 無しの commit を "missing prevData field" で捨てる(最初の 1 件だけ通る)ため、
  これが無いと 2 投稿目以降が Bluesky に届きません。
- relay にはホスト毎アカウント上限があります。アカウント数が増えたら
  Bluesky 運営に trusted domain 枠を相談してください。
- `masterRotationKey` は全ブリッジ DID の PLC rotation key です。漏洩すると
  全アカウントの DID を乗っ取れるため厳重に管理してください。
