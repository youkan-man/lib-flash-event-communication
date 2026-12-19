# lib-flash-event-communication

Python のオブジェクト同士が、相手のクラスやインスタンスを知らずにメッセージを交換するためのライブラリです。送信側と受信側でトピック名とペイロードの形式を共有します。Python 3.11 以上で動作し、実行時の外部依存はありません。

```sh
python -m pip install "git+https://github.com/youkan-man/lib-flash-event-communication.git"
```

## 温度を通知し、必要なときに現在値を問い合わせる

`Communicator` を継承し、受信するメソッドに `@on` を付けます。`host` を省略したオブジェクトがホストになります。この例では表示器がホストを兼ねます。

```python
from flash_event_communication import Communicator, Message, on


class Sensor(Communicator):
    def __init__(self, host: Communicator, name: str):
        self.latest: float | None = None
        super().__init__(host=host, name=name)

    def measure(self, value: float) -> None:
        self.latest = value
        self.publish("temperature.changed", value)

    @on("temperature.read")
    def read(self, message: Message[None]) -> float | None:
        return self.latest


class Display(Communicator):
    @on("temperature.changed")
    def show(self, message: Message[float]) -> None:
        print(f"{message.sender}  {message.payload} °C")


with Display(name="panel") as panel:
    sensor = Sensor(host=panel, name="room")
    logger = Communicator(host=panel)
    history = []
    logger.subscribe("temperature.changed", lambda m: history.append(m.payload))

    sensor.measure(23.5)  # 表示器と記録係の両方に通知
    assert history == [23.5]
    assert panel.request("temperature.read") == 23.5
```

センサーは表示器や記録係を保持しません。記録係を外してもセンサーのコードはそのまま使えます。通信だけを担当するホストが必要なら `host = Communicator()` で作成します。

## 送信先の選び方

| 同期 | 非同期 | 配信先 | 戻り値 |
| --- | --- | --- | --- |
| `publish(topic, payload)` | `await apublish(...)` | 自分以外でトピックが一致する全購読者 | 実行したハンドラー数。該当なしなら 0 |
| `send(target, topic, payload)` | `await asend(...)` | 指定した名前の参加者にある全該当ハンドラー | 実行したハンドラー数 |
| `request(topic, payload, target=...)` | `await arequest(...)` | トピックと任意の宛先に一致する 1 件 | ハンドラーの戻り値 |

- ペイロードは省略すると `None` になります。トピック名と宛先は大文字・小文字を区別して完全一致で照合します。
- `request` で宛先を省略すると、自分以外から応答者を探します。候補が複数なら、どのハンドラーも実行せずに `AmbiguousHandlerError` を送出します。センサーが複数なら `panel.request("temperature.read", target="room")` のように指定できます。
- `send` と `request` の該当先が 0 件なら `NoHandlerError` になります。応答値が `None` の場合と区別できます。
- `Message[T]` は `topic`、`sender`、`payload`、`target` を持ちます。`sender` と `target` は参加者の名前で、宛先を省略した場合の `target` は `None` です。メッセージの各フィールドは読み取り専用です。ペイロードは参照を共有するので、複数の受信先で書き換える場合は各自でコピーしてください。

## 送信元だけに別のメッセージを返す

ハンドラーの戻り値をその場で受け取る場合は `request` を使います。返答を独立したイベントとして扱う場合は `message.sender` を宛先にできます。

```python
from flash_event_communication import Communicator, Message, on


class Worker(Communicator):
    @on("job.start")
    def run(self, message: Message[int]) -> None:
        self.send(message.sender, "job.done", message.payload * 2)


with Communicator() as host:
    Worker(host=host, name="worker")
    client = Communicator(host=host)
    results = []
    with client.subscribe("job.done", lambda m: results.append(m.payload)):
        client.send("worker", "job.start", 21)
    assert results == [42]
```

## 非同期処理

`async def` にも同じ `@on` を使えます。非同期 API は同期・非同期の両方のハンドラーを順に実行し、応答を待ちます。同期 API に非同期ハンドラーを渡すとエラーになります。

```python
import asyncio
from flash_event_communication import Communicator, Message, on


class Counter(Communicator):
    @on("queue.size")
    async def size(self, message: Message[None]) -> int:
        await asyncio.sleep(0)
        return 3


async def main():
    with Communicator() as app:
        Counter(host=app)
        assert await app.arequest("queue.size") == 3


asyncio.run(main())
```

## 登録と終了

- 通信範囲は同じプロセスの同じホスト内です。参加者を `host=` に渡しても、その参加者と同じグループに入ります。別のホストで作ったグループには届きません。
- `name` の省略時は名前を自動生成します。グループ内で同じ名前を二重に登録すると `ValueError` になります。
- 独自の初期化処理がある場合、受信に必要な状態を用意してから `super().__init__(host=..., name=...)` を呼びます。継承した受信メソッドを上書きするときは、新しいメソッドに必要な `@on` を付けます。
- `handle = obj.subscribe(topic, handler)` で実行時にも購読できます。`handle.unsubscribe()` または `with` の終了で、その購読だけを解除できます。
- ホストは参加者を保持します。個別に離脱するには `obj.close()` を呼びます。ホストの `close()` または `with` の終了で、全員の購読と接続を解除します。終了後の通信には `ClosedError` が発生します。

## 配信中の動作

配信開始時に対象を確定します。処理中の購読・解除は次の配信から反映されます。ハンドラーは送信元のスレッドまたはタスクで動作し、実行中に別のメッセージを送れます。複数のスレッドから同時に送信する場合、ハンドラーが共有する状態の排他制御は利用側で行います。

`publish` と `send` は受信処理の例外が発生しても残りの配信を続け、最後に `ExceptionGroup` で報告します。`request` では応答者の例外をそのまま呼び出し元に伝えます。非同期 API も同様で、タスクのキャンセルはそのまま伝播します。

## 開発時のテスト

リポジトリのルートで実行します。

```sh
python -m pip install -e .
python -m unittest -v
```
