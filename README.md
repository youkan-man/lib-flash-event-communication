# lib-flash-event-communication

Python のオブジェクト同士が、相手のクラスやインスタンスを知らずにメッセージを交換するためのライブラリです。送信側と受信側でトピック名とペイロードの形式を共有します。Python 3.11 以上で動作し、実行時の外部依存はありません。

```sh
python -m pip install "git+https://github.com/youkan-man/lib-flash-event-communication.git"
```

## オブジェクトを作るだけで通信する

`Communicator` を継承したオブジェクトは、作成すると同じプロセスの既定グループに参加します。専用のホストも `connect()` も不要です。次の例では表示器がセンサーに現在の温度を問い合わせます。

```python
from flash_event_communication import Communicator, on


class Sensor(Communicator):
    @on("temperature.read", unpack=True)
    def read(self) -> float:
        return 23.5


class Display(Communicator):
    def temperature(self) -> float:
        return self.request("temperature.read")


sensor = Sensor()
display = Display()
assert display.temperature() == 23.5
```

既定グループは参加者を弱参照で管理します。受信を続ける間は、上の `sensor` のようにインスタンスを変数などに保持してください。`close()` を呼ぶか `with` を抜けると、そのオブジェクトだけが通信を終了します。

## 1つの宛先で複数の相手に送る

`target` は1つの正式名またはエイリアスです。複数の参加者が同じ宛先を使用できます。下の例では2台のセンサーに共通のエイリアス `"room"` を設定しています。

```python
from flash_event_communication import Communicator, on


class Sensor(Communicator):
    @on("read", unpack=True)
    def read(self) -> str:
        return str(self.name)


with Sensor() as left, Sensor() as right, Communicator() as panel:
    left.name = "left"
    right.name = "right"
    for sensor in (left, right):
        sensor.add_alias("room")

    assert panel.send("room", "read") == 2
    assert panel.request("read", target="room") == "left"
    assert panel.request_all("read", target="room") == ["left", "right"]
    assert panel.request_all("read", target="right") == ["right"]
    assert panel.request_all("read", target="missing") == []
```

`send` は全員に配信します。`request` は最初に一致したハンドラーだけを呼び出します。`request_all` は一致したハンドラーを順に呼び出し、戻り値を1件ずつリストに格納します。非同期版はそれぞれ `asend`、`arequest`、`arequest_all` です。

## 子クラスで受信処理をオーバーライドする

親クラスで `@on` を付けたメソッドは、子クラスで同名のメソッドを定義するだけで処理を差し替えられます。親のメッセージ名と `unpack` の設定を引き継ぐので、引数の受け取り方は親に合わせます。

```python
from flash_event_communication import Communicator, on


class Sensor(Communicator):
    @on("read", unpack=True)
    @on(b"\x01", unpack=True)
    def read(self, channel: int) -> int:
        return channel


class ScaledSensor(Sensor):
    def read(self, channel: int) -> int:
        return channel * 10


with ScaledSensor() as sensor, Communicator() as panel:
    assert panel.request("read", 3) == 30
    assert panel.request(b"\x01", 3) == 30
```

- 配信時に呼ばれるのは子のメソッドだけです。親の処理も利用する場合は、子のメソッド内で `super().read(channel)` を呼びます。
- 子の同名メソッドに `@on` を付けると、そのメソッドの受信設定をすべて置き換えます。たとえば `@on("read", unpack=True)` だけを付けると、上の例の `b"\x01"` は受信しなくなります。
- 別のメソッド名で同じトピックを登録すると、`send` と `request_all` では両方が受信します。`request` は最初のメソッドだけを実行します。

## 送信するメッセージ名を補完する

送信側の `Communicator[...]` に `typing.Literal` でメッセージ名を指定します。たとえば下の `panel.send("desk", "")` の第2引数で、Pyright は `"lamp.set"` と `"lamp.get"` を候補に出します。

```python
from typing import Literal

from flash_event_communication import Communicator, on

Commands = Literal["lamp.set", "lamp.get"]


class Panel(Communicator[Commands]):
    pass


class Lamp(Communicator):
    brightness = 0

    @on("lamp.set", unpack=True)
    def set_level(self, level: int, offset: int, *, limit: int = 100) -> None:
        self.brightness = min(level + offset, limit)

    @on("lamp.get", unpack=True)
    def get_level(self) -> int:
        return self.brightness


with Panel() as panel, Lamp() as lamp:
    lamp.name = "desk"

    panel.send("desk", "lamp.set", 70, 15, limit=80)
    assert panel.request("lamp.get", target="desk") == 80
```

- 継承クラスを作らず `panel = Communicator[Commands]()` と書いても同じ補完が使えます。受信側で同じ型を指定する必要はありません。
- `send` と `asend` は第2引数、`publish`、`apublish`、`request`、`arequest`、`request_all`、`arequest_all` は第1引数が補完対象です。
- `Literal` は送信するメッセージ名の静的な型指定です。受信するトピックは別に登録できます。引数の型や個数は受信メソッドの呼び出し時に決まります。型指定を省略した `Communicator()` でも従来どおり使えます。

## バイト列を名前に使う

正式名、別名、宛先、メッセージ名には `str` と `bytes` の両方が使えます。型注釈には `from flash_event_communication import Name` で `Name`（`str | bytes`）を使えます。

```python
from typing import Literal

from flash_event_communication import Communicator, on

Commands = Literal[b"\x01", b"\x02", "status"]


class Meter(Communicator):
    @on(b"\x01", unpack=True)
    def read(self, channel: int) -> int:
        return channel * 10


with Meter() as meter, Communicator[Commands]() as client:
    meter.name = b"\x00\xff"
    meter.aliases = ["meter", b"\x10"]

    assert client.request(b"\x01", 3, target=b"\x00\xff") == 30
    assert client.request(b"\x01", 3, target=b"\x10") == 30
    assert client.request(b"\x01", 3, target="meter") == 30
```

- `"read"` と `b"read"` は別の名前です。`Message.topic`、`sender`、`target` には送信時の型と値がそのまま入ります。
- バイト列は1バイト以上なら、ゼロや空白、UTF-8で表せない値も使えます。空の `b""` は指定できません。`aliases=b"abc"` は別名1件として登録されます。
- Pyright では `b""` の引用符内でバイト列の候補が出ます。バイト列だけを許可し、値を限定しない場合は `Communicator[bytes]()` を使えます。

## 位置引数とキーワード引数を受け取る

上の `@on("lamp.set", unpack=True)` では、受信メソッドに `70, 15, limit=80` がそのまま渡ります。実行時の登録でも `obj.subscribe("lamp.set", handler, unpack=True)` と指定できます。

送信者や宛先も参照したい場合は、既定の受け取り方で `Message` を使います。

```python
from flash_event_communication import Communicator, Message, on


class Recorder(Communicator):
    @on("lamp.set")
    def record(self, message: Message[int]) -> None:
        assert message.args == (70, 15)
        assert message.kwargs == {"limit": 80}
        assert message.payload == 70
        assert message.target == "desk"


with Recorder() as recorder, Communicator() as panel:
    recorder.name = "desk"
    panel.send("desk", "lamp.set", 70, 15, limit=80)
```

`payload` は先頭の位置引数です。従来の `payload=70` も `70` を1つ渡すのと同じです。位置引数がなければ `message.payload` は `None`、`message.args` は `()` です。明示的に `None` を1つ渡すと `message.args` は `(None,)` になります。`topic` と `payload`、宛先を指定するメソッドの `target` は送信 API が使う引数名です。

## 宛先とエイリアスを後から設定する

受信側の `name` が正式な宛先です。`aliases` に別名をいくつでも指定できます。送信側は `send` の第1引数、または `request` の `target=` に、正式名か別名を1つ指定します。`@on` には受け取りたいトピック名を指定します。

```python
from flash_event_communication import Communicator, Message, on


class Lamp(Communicator):
    power = False

    @on("power.set")
    def set_power(self, message: Message[bool]) -> None:
        self.power = message.payload

    @on("power.get")
    def get_power(self, message: Message[None]) -> bool:
        return self.power


with Lamp() as lamp, Communicator() as controller:
    lamp.name = "lamp-01"
    lamp.aliases = ["desk", "机の照明"]

    controller.send("desk", "power.set", True)
    assert controller.request("power.get", target="机の照明") is True
    assert controller.request("power.get", target="lamp-01") is True

    lamp.add_alias("worklight")
    lamp.remove_alias("desk")
    assert lamp.aliases == ("机の照明", "worklight")
```

- `name` は省略すると自動生成されます。`name` と `aliases` はいつでも変更できます。
- `lamp.aliases = [...]` は別名の一覧を置き換えます。1件ずつ変更するには `add_alias` と `remove_alias` を使います。正式名を変えると旧名は解放されます。
- 同じグループ内で他の参加者と正式名や別名を共有できます。自分の正式名を自分の別名にも指定すると `ValueError` になります。同じ参加者に同じ別名を複数回指定しても登録は1回です。
- `remove_alias` で外した別名や `close()` で離脱した参加者の宛先は、別の参加者に割り当てられます。別名の数は一斉通知の配信数や問い合わせの候補数に影響しません。
- `asend`、`arequest`、`arequest_all` でも同じ宛先が使えます。
- 作成時に設定が決まっていれば、従来どおり `Lamp(name="lamp-01", aliases=["desk"])` と書くこともできます。各引数は個別に省略できます。

## 温度を通知し、必要なときに現在値を問い合わせる

`Communicator` を継承し、受信するメソッドに `@on` を付けます。この例ではセンサーの測定値を表示器と記録係が受信します。

```python
from flash_event_communication import Communicator, Message, on


class Sensor(Communicator):
    def __init__(self):
        super().__init__()
        self.latest: float | None = None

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


with Sensor() as sensor, Display() as panel, Communicator() as logger:
    sensor.name = "room"
    history = []
    logger.subscribe("temperature.changed", lambda m: history.append(m.payload))

    sensor.measure(23.5)  # 表示器と記録係の両方に通知
    assert history == [23.5]
    assert panel.request("temperature.read") == 23.5
```

センサーは表示器や記録係を保持しません。記録係を外してもセンサーのコードはそのまま使えます。

## 送信先の選び方

| 同期 | 非同期 | 配信先 | 戻り値 |
| --- | --- | --- | --- |
| `publish(topic, *args, **kwargs)` | `await apublish(...)` | 自分以外でトピックが一致する全購読者 | 実行したハンドラー数。該当なしなら 0 |
| `send(target, topic, *args, **kwargs)` | `await asend(...)` | 正式名か別名で指定した参加者の全該当ハンドラー | 実行したハンドラー数 |
| `request(topic, *args, target=..., **kwargs)` | `await arequest(...)` | 最初に一致する 1 件 | ハンドラーの戻り値 |
| `request_all(topic, *args, target=..., **kwargs)` | `await arequest_all(...)` | 一致する全ハンドラー | 配信順のリスト。該当なしなら `[]` |

- ペイロードは省略すると `None` になります。トピック名と宛先は大文字・小文字を区別して完全一致で照合します。
- 宛先を指定すると、その宛先の登録順にトピックが一致する相手を探します。自分もその宛先を持つ場合は対象に含まれます。別名を外して再登録すると、その宛先の末尾に移ります。
- `request` と `request_all` で宛先を省略すると、自分以外の参加者をトピックの購読順に探します。同じ参加者に複数のハンドラーがある場合は、その中での登録順になります。
- `send` と `request` の該当先が 0 件なら `NoHandlerError` になります。応答値が `None` の場合と区別できます。
- `Message[T]` は `topic`、`sender`、`payload`、`target`、`args`、`kwargs` を持ちます。`sender` は常に送信元の正式名です。`target` には送信時に指定した正式名または別名がそのまま入り、宛先を省略すると `None` になります。各フィールドは読み取り専用です。引数の値は参照を共有するので、複数の受信先で書き換える場合は各自でコピーしてください。

## 送信元だけに別のメッセージを返す

ハンドラーの戻り値をその場で受け取る場合は `request` を使います。返答を独立したイベントとして扱う場合は `message.sender` を宛先にできます。返信はその正式名に一致する全員に届くので、個別に返信する場合は各参加者に固有の正式名を付け、共通の宛先にはエイリアスを使います。

```python
from flash_event_communication import Communicator, Message, on


class Worker(Communicator):
    @on("job.start")
    def run(self, message: Message[int]) -> None:
        self.send(message.sender, "job.done", message.payload * 2)


with Worker() as worker, Communicator() as client:
    worker.name = "worker"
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
    with Counter() as counter, Communicator() as app:
        assert await app.arequest("queue.size") == 3


asyncio.run(main())
```

## 通信範囲を分けたい場合

同じプロセス内で宛先やトピックが重なるときは、既存のオブジェクトをホストにしてグループを分けられます。たとえば `sensor.connect(panel)` を呼ぶと、既定グループにいた `sensor` と `panel` の2つだけが独立します。ほかのオブジェクトには、このグループのメッセージは届きません。

```python
from flash_event_communication import Communicator, on


class Sensor(Communicator):
    @on("read", unpack=True)
    def read(self) -> float:
        return 23.5


with Sensor() as sensor, Communicator() as panel, Communicator() as monitor:
    assert monitor.request("read") == 23.5
    sensor.connect(panel)
    assert panel.request("read") == 23.5
    assert monitor.request_all("read") == []

    sensor.connect()
    assert monitor.request("read") == 23.5
```

| 操作 | 結果 |
| --- | --- |
| `sensor.connect(panel)` または `sensor.host = panel` | `panel` のグループに参加します。`panel` が既定グループにいる場合は、`panel` をホストにしてグループを作ります。 |
| `sensor.connect()` | 既定グループに戻ります。 |
| `sensor.disconnect()` または `sensor.host = None` | グループを離れて単独で動作します。後で再接続できます。 |
| `sensor.close()` | 購読と通信を終了します。終了後は再接続できません。 |

- 作成時に通信範囲を限定する場合は `Sensor(host=panel)` と書けます。独自の `__init__` では `super().__init__()` に必要な引数だけを渡します。
- グループを移っても正式名、別名、受信メソッド、実行時の購読は引き継がれます。`handle = obj.subscribe(topic, handler)` で登録した購読は、移動後も `handle.unsubscribe()` で解除できます。
- `obj.host` は明示的に指定したグループのホストを返します。既定グループの参加者とホスト自身では `None` になります。
- 明示的に作ったグループではホストが参加者を保持します。ホストが `close()` を呼ぶか `with` を抜けると、接続中の全員が通信を終了します。ホストを移動する場合は、先にほかの参加者を移動または切断してください。

## 配信中の動作

配信開始時に対象を確定します。処理中の購読・解除は次の配信から反映されます。ハンドラーは送信元のスレッドまたはタスクで動作し、実行中に別のメッセージを送れます。複数のスレッドから同時に送信する場合、ハンドラーが共有する状態の排他制御は利用側で行います。

`publish`、`send`、`request_all` は受信処理の例外が発生しても残りの配信を続け、最後に `ExceptionGroup` で報告します。`request` は最初の応答者が例外を送出するとそのまま呼び出し元に伝え、次の応答者を呼び出しません。非同期 API も同様で、タスクのキャンセルはそのまま伝播します。

## 開発時のテスト

リポジトリのルートで実行します。

```sh
python -m pip install -e .
python -m unittest -v
```

メッセージ名の静的な型チェックは、開発環境に Pyright または mypy をインストールして実行できます。テストには誤った名前を検出できなくなった場合のチェックも含みます。

```sh
pyright src tests/typing_topics.py
mypy --strict src tests/typing_topics.py
```
