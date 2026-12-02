#!/usr/bin/env python3
"""大华蓝牙实验数据接收器

将本文件保存到电脑，在该目录打开终端。建议使用 Python 3.11 或更新版本。
首次使用请在自己的 Python 环境中安装依赖：
    python -m pip install bleak

交互输入仪器名称：
    python 蓝牙接收.py

直接指定仪器名称，也可以指定输出目录：
    python 蓝牙接收.py --name "我的仪器"
    python 蓝牙接收.py --name "我的仪器" --output "实验数据"

macOS 上若 Python 命令为 python3，请将上述命令中的 python 换成 python3。
看到“已连接”后，在仪器面板上发送数据。每次连接的 CSV 和原始蓝牙记录
保存在独立目录中，默认为本文件旁的“接收记录”。按 Ctrl+C 可停止接收。
"""

import argparse
import asyncio
import csv
import json
import struct
import sys
from contextlib import ExitStack
from datetime import datetime, timezone
from pathlib import Path
from tempfile import mkdtemp

DEFAULT_NAME = "linklink"
DEFAULT_OUTPUT = Path(__file__).resolve().parent / "接收记录"


def uuid(short):
    return f"0000{short}-0000-1000-8000-00805f9b34fb"


SERVICE, WRITE, V2, LEGACY = (uuid(s) for s in ("a002", "c304", "c305", "c306"))
MAGIC = b"\xee\xbe"


def frames(buffer, chunk, binary):
    """从通知流取完整帧；仪器可能拆分一帧或将多帧放在同一个通知里。"""
    buffer.extend(chunk)
    while buffer:
        start = buffer.find(MAGIC)
        if start < 0:
            buffer[:] = b"\xee" if buffer[-1] == 0xee else b""
            return
        del buffer[:start]
        if len(buffer) < 5:
            return
        if binary:
            if buffer[3] == 0:
                del buffer[:2]
                continue
            size = 5 + buffer[3]
        else:
            end = buffer.find(b"\r\n", 5)
            if end < 0:
                if len(buffer) > 8192:
                    del buffer[:2]
                    continue
                return
            size = end + 3
        if len(buffer) < size:
            return
        frame = bytes(buffer[:size])
        del buffer[:size]
        yield frame


class LegacyTable:
    """相邻同号行是重传或更新；只保留最新的有效行。"""

    def __init__(self, directory, files):
        self.path = directory / "实验数据.csv"
        self.files = files
        self.file = None
        self.last_id = None
        self.last_offset = 0
        self.count = 0

    def accept(self, payload):
        fields = payload.decode("utf-8").split(",")
        if len(fields) < 3 or len(fields) % 2 == 0:
            raise ValueError("旧协议行的列号和值不成对")
        columns = {int(k): v for k, v in zip(fields[1::2], fields[2::2])}
        if min(columns) < 1 or max(columns) > 16384:
            raise ValueError("列号越界")
        row = [columns.get(col, "") for col in range(1, max(columns) + 1)]
        if self.file is None:
            self.file = self.files.enter_context(self.path.open("x+", encoding="utf-8-sig", newline=""))
        if fields[0] == self.last_id:
            self.file.seek(self.last_offset)
            self.file.truncate()
        else:
            self.last_offset = self.file.tell()
            self.count += 1
        self.last_id = fields[0]
        csv.writer(self.file).writerow(row)
        self.file.flush()
        if self.count == 1 or self.count % 100 == 0:
            print(f"已保存 {self.count} 行（含表头）", flush=True)


class BinaryTables:
    """C305 使用分组确认。按序重组完整分组后，才向 CSV 提交数据。"""

    TYPES = ("i", "q", "f", "d")

    def __init__(self, directory, files):
        self.directory = directory
        self.files = files
        self.last_end = None
        self.last_ack = None
        self.pending = {}
        self.names = {}
        self.columns = []
        self.layout = None
        self.file = None
        self.writer = None
        self.table_number = 0

    def open_table(self):
        self.table_number += 1
        path = self.directory / f"实验数据_V2_{self.table_number:02d}.csv"
        self.file = self.files.enter_context(path.open("x", encoding="utf-8-sig", newline=""))
        self.writer = csv.writer(self.file)
        self.writer.writerow([self.names.get(col, str(col)) for col, _, _ in self.columns])
        self.file.flush()
        print(f"正在保存 {path.name}", flush=True)

    def apply(self, kind, payload):
        if kind == 0x51:
            fields = payload.decode("utf-8").split(",")
            self.names = {int(k): v for k, v in zip(fields[::2], fields[1::2])}
            self.columns = []
            self.layout = None
            if self.file:
                self.file.close()
                self.file = None
        elif kind == 0x52:
            if not payload or len(payload) % 3:
                raise ValueError("V2 列定义长度不正确")
            self.columns = list(struct.iter_unpack("BBB", payload))
            if any(typ >= len(self.TYPES) for _, typ, _ in self.columns):
                raise ValueError("未知 V2 列类型")
            self.layout = struct.Struct("<" + "".join(self.TYPES[t] for _, t, _ in self.columns))
            if self.file:
                self.file.close()
            self.open_table()
        elif kind == 0x53:
            if self.layout is None or len(payload) % self.layout.size:
                raise ValueError("V2 数据长度与表头不符")
            if not self.file:
                self.open_table()
            for row in self.layout.iter_unpack(payload):
                self.writer.writerow([f"{v:.{d}f}" if t >= 2 and d else v
                                      for v, (_, t, d) in zip(row, self.columns)])
            self.file.flush()
        elif kind == 0x55 and self.file:
            self.file.close()
            self.file = None

    def receive(self, frame):
        kind, seq, payload = frame[2], frame[4], frame[5:-1]
        if kind not in range(0x51, 0x56):
            return None
        if kind != 0x54:
            if kind == 0x51:
                if not payload or payload.endswith(b","):
                    return None
                # 每次新传输从表头建立序号基准，序号可以从任意字节开始。
                if seq not in self.pending and (self.last_end is None or
                        not 1 <= (seq - self.last_end) % 256 <= 9):
                    self.pending.clear()
                    self.last_end, self.last_ack = (seq - 1) % 256, None
            if self.last_end is not None and 1 <= (seq - self.last_end) % 256 <= 9:
                self.pending[seq] = kind, payload
            return None
        if seq == self.last_end and self.last_ack is not None:
            return self.last_ack
        if self.last_end is None:
            return None
        distance = (seq - self.last_end) % 256
        if not 1 <= distance <= 10:
            return None
        expected = [(self.last_end + step) % 256 for step in range(1, distance)]
        received = [n for n in expected if n in self.pending]
        ids = bytes(received + [seq])
        ack = (b"\xee\xeb\x5f" + bytes([len(ids)]) + ids).ljust(14, b"\0")
        ack += bytes([sum(ack) & 255])
        if received == expected:
            for n in expected:
                self.apply(*self.pending.pop(n))
            self.last_end, self.last_ack = seq, ack
        return ack


class Recorder:
    def __init__(self, directory, files):
        self.raw = files.enter_context((directory / "蓝牙记录.jsonl").open("x", encoding="utf-8"))
        self.legacy = LegacyTable(directory, files)
        self.binary = BinaryTables(directory, files)
        self.buffers = {LEGACY: bytearray(), V2: bytearray()}

    def record(self, channel, chunk):
        entry = {"time": datetime.now(timezone.utc).isoformat(), "event": "rx",
                 "channel": channel, "hex": chunk.hex()}
        self.raw.write(json.dumps(entry) + "\n")
        self.raw.flush()

    def decode(self, channel, chunk):
        for frame in frames(self.buffers[channel], chunk, channel == V2):
            if sum(frame[:-1]) & 255 != frame[-1]:
                print("帧校验失败，等待仪器重传。", file=sys.stderr)
                if channel == LEGACY:
                    yield b"error\r\n"
                continue
            if channel == V2:
                ack = self.binary.receive(frame)
                if ack is not None:
                    yield ack
            else:
                try:
                    self.legacy.accept(frame[5:-3])
                except ValueError as exc:
                    print(f"数据行无法解析：{exc}", file=sys.stderr)
                    yield b"error\r\n"
                else:
                    yield b"ok\r\n"


async def receive(name, output, timeout):
    from bleak import BleakClient, BleakScanner

    target = name.strip().casefold()

    def matches(device, advertisement):
        return any(value and value.strip().casefold() == target
                   for value in (advertisement.local_name, device.name))

    print(f"正在搜索「{name}」……", flush=True)
    device = await BleakScanner.find_device_by_filter(matches, timeout=timeout)
    if device is None:
        raise RuntimeError(f"{timeout:g} 秒内未发现「{name}」。请确认设备名称、蓝牙广播以及其他接收端的连接状态。")

    queue = asyncio.Queue()
    async with BleakClient(device, disconnected_callback=lambda _: queue.put_nowait(None)) as client:
        service = client.services.get_service(SERVICE)
        if service is None:
            raise RuntimeError("设备缺少大华 A002 数据服务。")
        writer = service.get_characteristic(WRITE)
        if writer is None or not {"write", "write-without-response"}.intersection(writer.properties):
            raise RuntimeError("设备缺少可写的 C304 确认通道。")
        streams = [c for c in service.characteristics if c.uuid.lower() in (LEGACY, V2)
                   and {"notify", "indicate"}.intersection(c.properties)]
        if not streams:
            raise RuntimeError("设备缺少 C305/C306 数据通知通道。")
        output.mkdir(parents=True, exist_ok=True)
        directory = Path(mkdtemp(prefix=datetime.now().strftime("%Y-%m-%d_%H-%M-%S_"), dir=output))
        with ExitStack() as files:
            recorder = Recorder(directory, files)
            def notified(char, data):
                queue.put_nowait((char.uuid.lower(), bytes(data)))

            live = []
            for char in streams:
                try:
                    await client.start_notify(char, notified)
                except Exception as exc:
                    print(f"订阅 {char.uuid[4:8].upper()} 失败：{exc}", file=sys.stderr)
                else:
                    live.append(char.uuid[4:8].upper())
            if not live:
                raise RuntimeError("未能订阅任何数据通道。")
            print(f"已连接「{name}」，已订阅 {', '.join(live)}。请在仪器上发送数据。\n"
                  f"保存目录：{directory}\n按 Ctrl+C 停止接收。", flush=True)
            try:
                while True:
                    item = await queue.get()
                    if item is None:
                        print("设备已断开。")
                        return
                    channel, chunk = item
                    recorder.record(channel, chunk)
                    for ack in recorder.decode(channel, chunk):
                        if client.is_connected:
                            await client.write_gatt_char(writer, ack, response="write" in writer.properties)
            finally:
                # 退出时保留回调已经收到、尚在队列里的通知。
                while not queue.empty():
                    item = queue.get_nowait()
                    if item is not None:
                        recorder.record(*item)
                        list(recorder.decode(*item))
                if any(recorder.buffers.values()) or recorder.binary.pending:
                    print("停止时仍有不完整的数据帧或分组，原始通知已保留。", file=sys.stderr)
                print(f"本次记录：{directory}", flush=True)


def main():
    parser = argparse.ArgumentParser(description="按名称连接大华蓝牙实验仪，接收数据并保存 CSV。")
    parser.add_argument("-n", "--name", help="仪器的蓝牙名称；省略时交互输入")
    parser.add_argument("-o", "--output", type=Path, default=DEFAULT_OUTPUT, help="保存目录（默认：脚本旁的接收记录）")
    parser.add_argument("--timeout", type=float, default=30, help="搜索时长，单位秒，默认 30")
    args = parser.parse_args()
    name = args.name
    if name is None:
        name = input(f"仪器蓝牙名称 [回车使用 {DEFAULT_NAME}]：").strip() or DEFAULT_NAME
    if not name.strip() or not 0 < args.timeout < float("inf"):
        parser.error("设备名不能为空，搜索时长必须为正数。")
    try:
        asyncio.run(receive(name.strip(), args.output.expanduser().resolve(), args.timeout))
    except KeyboardInterrupt:
        print("已停止接收。")
    except ModuleNotFoundError as exc:
        print(f"缺少依赖 {exc.name}。请使用已安装 bleak 的 Python 运行。", file=sys.stderr)
        return 1
    except Exception as exc:
        print(f"接收失败：{exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
