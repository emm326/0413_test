"""Per-node CSV with run/sequence de-duplication, diagnostics and PPS sync output."""

import csv
import json
from collections import OrderedDict
from datetime import datetime, timedelta, timezone, tzinfo
from pathlib import Path

UTC_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
PPS_SAMPLE_HEADER = [
    "raw_sample_index",
    "logical_sample_index",
    "raw_datetime",
    "sync_datetime",
    "ax",
    "ay",
    "az",
]
PPS_TIMESTAMP_FORMAT = "YYYY/M/D HH:MM:SS.ffff"


class Recorder:
    def __init__(
        self,
        root,
        mode="raw",
        pps_output_root=None,
        pps_capture_name="acceleration.csv",
        pps_timezone="Asia/Hong_Kong",
        pps_gap_policy="intersection",
        pps_write_wide=False,
    ):
        if mode not in ("raw", "pps"):
            raise ValueError("recorder mode must be raw or pps")
        if pps_gap_policy not in ("intersection", "union"):
            raise ValueError("pps_gap_policy must be intersection or union")
        self.root = Path(root)
        self.mode = mode
        self.pps_output_root = (
            Path(pps_output_root) if pps_output_root else self.root / "pps_aligned"
        )
        capture_name = Path(str(pps_capture_name or "acceleration.csv")).name
        self.pps_capture_name = capture_name or "acceleration.csv"
        self.pps_timezone_name = str(pps_timezone or "Asia/Hong_Kong")
        self.pps_tz = self._make_timezone(pps_timezone)
        self.pps_gap_policy = pps_gap_policy
        self.pps_write_wide = bool(pps_write_wide)
        self.files = {}
        self.pps_files = {}
        self.seen = OrderedDict()
        self.stats = {}
        self.pending = {}
        self.expected = {}
        self.next_sample_index = {}
        self.logical_ranges = {}
        self.runs = {}
        self.finalized_runs = set()
        self.pps_results = {}

    @staticmethod
    def _make_timezone(value):
        if isinstance(value, tzinfo):
            return value
        name = str(value or "Asia/Hong_Kong")
        # Hong Kong has no daylight saving time, so a fixed +08:00 rule is exact.
        if name in ("Asia/Hong_Kong", "Hong_Kong", "HKT", "+08:00"):
            return timezone(timedelta(hours=8), "Asia/Hong_Kong")
        if name.upper() == "UTC":
            return timezone.utc
        try:
            from zoneinfo import ZoneInfo

            return ZoneInfo(name)
        except Exception as exc:  # pragma: no cover - depends on host tz database
            raise ValueError(f"无法加载时区{name}：{exc}") from exc

    def register_run(self, run, start_us, targets, rate):
        self.runs[int(run)] = {
            "start_us": int(start_us),
            "targets": tuple(int(n) for n in targets),
            "rate": int(rate),
        }

    def record(self, frame, metadata):
        key = (frame.node, frame.run, frame.sequence)
        node_key = (frame.node, frame.run)
        stats = self.stats.setdefault(
            node_key,
            {
                "packets": 0,
                "samples": 0,
                "ordered_packets": 0,
                "ordered_samples": 0,
                "duplicates": 0,
                "flagged_packets": 0,
                "latency_count": 0,
                "latency_within_10s": 0,
                "max_latency_ms": 0.0,
            },
        )
        if key in self.seen:
            stats["duplicates"] += 1
            return False
        self.seen[key] = True
        if len(self.seen) > 100000:
            self.seen.popitem(last=False)
        if node_key not in self.files:
            folder = self.root / f"run_{frame.run}" / f"sensor{frame.node}"
            folder.mkdir(parents=True, exist_ok=True)
            # A new run file is append-only; existing acquisition is never truncated.
            sample_path = folder / "acceleration.csv"
            packet_path = folder / "packets.csv"
            sample_new = not sample_path.exists() or not sample_path.stat().st_size
            packet_new = not packet_path.exists() or not packet_path.stat().st_size
            sample_file = sample_path.open("a", newline="", encoding="utf-8")
            packet_file = packet_path.open("a", newline="", encoding="utf-8")
            samples = csv.writer(sample_file)
            packets = csv.writer(packet_file)
            if sample_new:
                samples.writerow(["datetime", "ax", "ay", "az"])
            if packet_new:
                packets.writerow(
                    [
                        "sequence",
                        "first_utc_us",
                        "rate_hz",
                        "count",
                        "range_g",
                        "flags",
                        "freq_mhz",
                        "rssi_dbm",
                        "snr_db",
                        "received_utc_us",
                        "last_sample_latency_ms_estimated",
                    ]
                )
            self.files[node_key] = (sample_file, packet_file, samples, packets)
            if self.mode == "pps":
                pps_path = folder / "pps_samples.csv"
                pps_new = not pps_path.exists() or not pps_path.stat().st_size
                pps_file = pps_path.open("a", newline="", encoding="utf-8")
                pps_writer = csv.writer(pps_file)
                if pps_new:
                    pps_writer.writerow(PPS_SAMPLE_HEADER)
                self.pps_files[node_key] = (pps_file, pps_writer)
        sample_file, packet_file, samples, packets = self.files[node_key]
        received_utc = metadata.get("received_utc_us")
        last_sample_utc = frame.epoch_us + (frame.count - 1) * 1_000_000 // frame.rate
        latency_ms = (received_utc - last_sample_utc) / 1000 if received_utc is not None else ""
        packets.writerow(
            [
                frame.sequence,
                frame.epoch_us,
                frame.rate,
                frame.count,
                frame.range_g,
                frame.flags,
                metadata.get("freq"),
                metadata.get("rssi"),
                metadata.get("lsnr"),
                metadata.get("received_utc_us"),
                latency_ms,
            ]
        )
        packet_file.flush()
        stats["packets"] += 1
        stats["samples"] += frame.count
        stats["flagged_packets"] += bool(frame.flags & 12)
        if latency_ms != "":
            stats["latency_count"] += 1
            stats["latency_within_10s"] += latency_ms <= 10000
            stats["max_latency_ms"] = max(stats["max_latency_ms"], latency_ms)
        pending = self.pending.setdefault(node_key, {})
        pending[frame.sequence] = frame
        self.expected.setdefault(node_key, 0)
        self._flush(node_key, force=len(pending) > 256)
        return True

    def _flush(self, key, force=False):
        pending = self.pending[key]
        expected = self.expected[key]
        file, _, writer, _ = self.files[key]
        stats = self.stats[key]
        while pending:
            if expected not in pending:
                if not force:
                    break
                first = min(pending)
                if first < expected:
                    # Retain late retransmissions separately without disordering the primary CSV.
                    frame = pending.pop(first)
                    late_path = (
                        self.root
                        / f"run_{frame.run}"
                        / f"sensor{frame.node}"
                        / "late_acceleration.csv"
                    )
                    new = not late_path.exists()
                    with late_path.open("a", newline="", encoding="utf-8") as late:
                        late_writer = csv.writer(late)
                        if new:
                            late_writer.writerow(["datetime", "ax", "ay", "az"])
                        self._write_samples(frame, late_writer)
                    stats["late_samples"] = stats.get("late_samples", 0) + frame.count
                    continue
                stats["unresolved_packet_gaps"] = (
                    stats.get("unresolved_packet_gaps", 0) + first - expected
                )
                expected = first
            frame = pending.pop(expected)
            self._write_ordered_samples(key, frame, writer)
            stats["ordered_packets"] += 1
            expected += 1
        self.expected[key] = expected
        file.flush()
        if key in self.pps_files:
            self.pps_files[key][0].flush()

    @staticmethod
    def _iter_samples(frame):
        scale = frame.range_g / 32768.0
        for i, (x, y, z) in enumerate(frame.samples()):
            t = frame.epoch_us + i * 1_000_000 // frame.rate
            text = datetime.fromtimestamp(t / 1_000_000, timezone.utc).isoformat(
                timespec="microseconds"
            )
            yield i, text, x * scale, y * scale, z * scale

    @classmethod
    def _write_samples(cls, frame, writer):
        for _, text, ax, ay, az in cls._iter_samples(frame):
            writer.writerow([text, ax, ay, az])

    @staticmethod
    def _logical_index(start_us, rate, epoch_us):
        """Nearest integer sample index on the shared PPS grid."""
        numerator = (int(epoch_us) - int(start_us)) * int(rate)
        quotient, remainder = divmod(numerator, 1_000_000)
        if remainder * 2 >= 1_000_000:
            quotient += 1
        return quotient

    def _write_ordered_samples(self, key, frame, writer):
        raw_start = self.next_sample_index.setdefault(key, 0)
        pps = self.pps_files.get(key)
        stats = self.stats[key]
        start_us = None
        rate = int(frame.rate)
        first_index = raw_start
        ranges = None
        if pps:
            info = self.runs.get(frame.run, {})
            start_us = info.get("start_us")
            rate = int(info.get("rate") or frame.rate)
            if start_us is not None:
                first_index = self._logical_index(start_us, rate, frame.epoch_us)
            ranges = self.logical_ranges.setdefault(key, [])
        for i, raw_text, ax, ay, az in self._iter_samples(frame):
            writer.writerow([raw_text, ax, ay, az])
            if pps:
                logical = first_index + i
                last_end = ranges[-1][1] if ranges else None
                if last_end is not None and logical <= last_end:
                    stats["logical_duplicates"] = stats.get("logical_duplicates", 0) + 1
                    continue
                sync_text = (
                    self._sync_text(start_us, rate, logical)
                    if start_us is not None
                    else raw_text
                )
                pps[1].writerow(
                    [raw_start + i, logical, raw_text, sync_text, ax, ay, az]
                )
                if ranges and logical == ranges[-1][1] + 1:
                    ranges[-1][1] = logical
                else:
                    ranges.append([logical, logical])
        self.next_sample_index[key] = raw_start + frame.count
        stats["ordered_samples"] += frame.count
        stats["raw_first_utc_us"] = stats.get("raw_first_utc_us", frame.epoch_us)
        stats["raw_last_utc_us"] = frame.epoch_us + (frame.count - 1) * 1_000_000 // frame.rate

    def finalize_run(self, run, targets=None, complete=True):
        run = int(run)
        if run in self.finalized_runs:
            return self.pps_results.get(run, {})
        info = self.runs.get(run, {})
        target_nodes = tuple(int(n) for n in (targets or info.get("targets") or ()))
        for node in target_nodes:
            key = (node, run)
            if key in self.pending:
                self._flush(key, force=True)
            if key in self.pps_files:
                self.pps_files[key][0].flush()
        if self.mode != "pps":
            self.finalized_runs.add(run)
            return {}
        result = self._finalize_pps(run, target_nodes, info, complete=complete)
        self.pps_results[run] = result
        self.finalized_runs.add(run)
        return result

    def _pps_folder(self, run):
        """Intermediate folder: raw PPS index plus a manifest kept for compatibility."""
        return self.root / f"run_{run}" / "pps_sync"

    def _pps_output_folder(self, run):
        return self.pps_output_root / f"run_{run}"

    def _pps_source_path(self, node, run):
        return self.root / f"run_{run}" / f"sensor{node}" / "pps_samples.csv"

    def _sync_text(self, start_us, rate, index):
        t_us = int(start_us) + int(index) * 1_000_000 // int(rate)
        moment = (UTC_EPOCH + timedelta(microseconds=t_us)).astimezone(self.pps_tz)
        rounded_us = (moment.microsecond + 50) // 100 * 100
        if rounded_us >= 1_000_000:
            moment = moment.replace(microsecond=0) + timedelta(seconds=1)
            rounded_us = 0
        return (
            f"{moment.year}/{moment.month}/{moment.day} "
            f"{moment:%H:%M:%S}.{rounded_us // 100:04d}"
        )

    def _capture_date_text(self, start_us):
        moment = (UTC_EPOCH + timedelta(microseconds=int(start_us))).astimezone(self.pps_tz)
        return moment.strftime("%Y%m%d")

    @staticmethod
    def _intersect_ranges(range_lists):
        if not range_lists:
            return []
        result = [list(item) for item in range_lists[0]]
        for ranges in range_lists[1:]:
            merged = []
            i = j = 0
            while i < len(result) and j < len(ranges):
                first = max(result[i][0], ranges[j][0])
                last = min(result[i][1], ranges[j][1])
                if first <= last:
                    merged.append([first, last])
                if result[i][1] < ranges[j][1]:
                    i += 1
                else:
                    j += 1
            result = merged
            if not result:
                break
        return result

    @staticmethod
    def _union_ranges(range_lists):
        items = sorted(
            [list(item) for ranges in range_lists for item in ranges],
            key=lambda item: item[0],
        )
        result = []
        for first, last in items:
            if result and first <= result[-1][1] + 1:
                result[-1][1] = max(result[-1][1], last)
            else:
                result.append([first, last])
        return result

    @staticmethod
    def _subtract_ranges(base_ranges, present_ranges):
        result = []
        j = 0
        for base_first, base_last in base_ranges:
            cursor = base_first
            while j < len(present_ranges) and present_ranges[j][1] < cursor:
                j += 1
            k = j
            while k < len(present_ranges) and present_ranges[k][0] <= base_last:
                first, last = present_ranges[k]
                if first > cursor:
                    result.append([cursor, min(first - 1, base_last)])
                cursor = max(cursor, last + 1)
                if cursor > base_last:
                    break
                k += 1
            if cursor <= base_last:
                result.append([cursor, base_last])
        return result

    @staticmethod
    def _count_ranges(ranges):
        return sum(last - first + 1 for first, last in ranges)

    @staticmethod
    def _iter_pps_rows(path):
        with Path(path).open(newline="", encoding="utf-8") as stream:
            reader = csv.DictReader(stream)
            if reader.fieldnames != PPS_SAMPLE_HEADER:
                raise ValueError("pps_samples.csv表头不符合当前版本")
            for row in reader:
                yield int(row["logical_sample_index"]), row

    @classmethod
    def _advance_to(cls, rows, target):
        for index, row in rows:
            if index >= target:
                return index, row
        return None

    def _validate_pps_source(self, node, run, item):
        ranges = []
        count = 0
        for index, _ in self._iter_pps_rows(self._pps_source_path(node, run)):
            if ranges and index == ranges[-1][1] + 1:
                ranges[-1][1] = index
            elif ranges and index <= ranges[-1][1]:
                raise ValueError(f"逻辑样本序号非递增：{ranges[-1][1]}->{index}")
            else:
                ranges.append([index, index])
            count += 1
        if ranges != item["logical_ranges"]:
            raise ValueError("逻辑样本序号范围与记录不一致")
        if count != item["sample_count"]:
            raise ValueError(f"文件样本数{count}与记录{item['sample_count']}不一致")
        return count

    def _manifest_payload(
        self,
        run,
        valid,
        reasons,
        warnings,
        start_us,
        rate,
        nodes,
        common_ranges,
        output_ranges,
        rows,
    ):
        return {
            "mode": "pps",
            "run": run,
            "valid": bool(valid),
            "reasons": list(reasons),
            "warnings": list(warnings),
            "start_utc_us": start_us,
            "rate_hz": rate,
            "time_axis_source": "pps_grid_start_plus_logical_index",
            "timezone": self.pps_timezone_name,
            "timestamp_format": PPS_TIMESTAMP_FORMAT,
            "gap_policy": self.pps_gap_policy,
            "physical_sample_sync": False,
            "targets": [int(n) for n in nodes],
            "common_first_index": common_ranges[0][0] if common_ranges else None,
            "common_last_index": common_ranges[-1][1] if common_ranges else None,
            "common_ranges": common_ranges,
            "output_ranges": output_ranges,
            "rows": rows,
            "capture_name": self.pps_capture_name,
            "output_root": str(self._pps_output_folder(run)),
            "nodes": nodes,
            "generated_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        }

    def _write_manifest(self, run, payload):
        text = json.dumps(payload, ensure_ascii=False, indent=2)
        for folder in (self._pps_folder(run), self._pps_output_folder(run)):
            folder.mkdir(parents=True, exist_ok=True)
            (folder / "manifest.json").write_text(text, encoding="utf-8")

    def _finalize_pps(self, run, target_nodes, info, complete=True):
        folder = self._pps_folder(run)
        folder.mkdir(parents=True, exist_ok=True)
        self._pps_output_folder(run).mkdir(parents=True, exist_ok=True)
        start_us = info.get("start_us")
        rate = info.get("rate")
        reasons = []
        warnings = []
        if not complete:
            reasons.append("运行未正常结束")
        if not target_nodes:
            reasons.append("没有目标节点")
        if not start_us:
            reasons.append("缺少运行启动时间")
        if rate not in (50, 100):
            reasons.append("采样频率无效")
        nodes = {}
        for node in target_nodes:
            key = (node, run)
            stats = self.stats.get(key, {})
            ranges = [list(item) for item in self.logical_ranges.get(key, [])]
            item = {
                "packets": stats.get("packets", 0),
                "samples": stats.get("samples", 0),
                "ordered_packets": stats.get("ordered_packets", 0),
                "ordered_samples": stats.get("ordered_samples", 0),
                "duplicates": stats.get("duplicates", 0),
                "logical_duplicates": stats.get("logical_duplicates", 0),
                "unresolved_packet_gaps": stats.get("unresolved_packet_gaps", 0),
                "late_samples": stats.get("late_samples", 0),
                "raw_first_utc_us": stats.get("raw_first_utc_us"),
                "raw_last_utc_us": stats.get("raw_last_utc_us"),
                "logical_ranges": ranges,
                "sample_count": self._count_ranges(ranges),
                "first_index": ranges[0][0] if ranges else None,
                "last_index": ranges[-1][1] if ranges else None,
                "logical_index_gaps": sum(
                    max(0, ranges[i][0] - ranges[i - 1][1] - 1)
                    for i in range(1, len(ranges))
                ),
            }
            if start_us and item["raw_first_utc_us"] is not None:
                item["raw_start_offset_us"] = item["raw_first_utc_us"] - start_us
            if start_us and item["raw_last_utc_us"] is not None:
                item["raw_end_offset_us"] = item["raw_last_utc_us"] - start_us
            if item["raw_first_utc_us"] is not None and item["raw_last_utc_us"] is not None:
                item["raw_span_us"] = item["raw_last_utc_us"] - item["raw_first_utc_us"]
            if not item["packets"]:
                reasons.append(f"节点{node}未收到数据")
            if item["logical_duplicates"]:
                warnings.append(f"节点{node}逻辑序号重复{item['logical_duplicates']}个")
            if item["unresolved_packet_gaps"]:
                warnings.append(
                    f"节点{node}有未补齐包缺口{item['unresolved_packet_gaps']}，对应时间空档已保留"
                )
            if item["late_samples"]:
                warnings.append(f"节点{node}有迟到样本{item['late_samples']}，未纳入对齐时间轴")
            if not item["sample_count"]:
                reasons.append(f"节点{node}没有可对齐样本")
            source = self._pps_source_path(node, run)
            item["source_exists"] = source.is_file()
            if not source.is_file():
                reasons.append(f"节点{node}缺少pps_samples.csv")
            nodes[str(node)] = item
        overall_first = min(
            (item["first_index"] for item in nodes.values() if item["first_index"] is not None),
            default=None,
        )
        overall_last = max(
            (item["last_index"] for item in nodes.values() if item["last_index"] is not None),
            default=None,
        )
        if overall_first is not None and overall_last is not None:
            for item in nodes.values():
                item["missing_ranges"] = self._subtract_ranges(
                    [[overall_first, overall_last]], item["logical_ranges"]
                )
        common_ranges = self._intersect_ranges(
            [item["logical_ranges"] for item in nodes.values() if item["logical_ranges"]]
        )
        if not common_ranges:
            reasons.append("没有公共样本序号")
        if self.pps_gap_policy == "intersection":
            output_ranges = common_ranges
        else:
            output_ranges = self._union_ranges(
                [item["logical_ranges"] for item in nodes.values()]
            )
        rows = self._count_ranges(output_ranges) if not reasons else 0
        if not reasons:
            for node in target_nodes:
                item = nodes[str(node)]
                try:
                    item["source_rows"] = self._validate_pps_source(node, run, item)
                except (OSError, ValueError, KeyError) as exc:
                    reasons.append(f"节点{node}同步源文件无效：{exc}")
        if reasons:
            payload = self._manifest_payload(
                run, False, reasons, warnings, start_us, rate, nodes, common_ranges, [], 0
            )
            self._write_manifest(run, payload)
            return payload
        try:
            self._write_aligned_outputs(
                run, target_nodes, nodes, output_ranges, start_us, rate
            )
        except (OSError, ValueError) as exc:
            reasons.append(f"对齐文件生成失败：{exc}")
            payload = self._manifest_payload(
                run, False, reasons, warnings, start_us, rate, nodes, common_ranges, [], 0
            )
            self._write_manifest(run, payload)
            return payload
        payload = self._manifest_payload(
            run,
            True,
            reasons,
            warnings,
            start_us,
            rate,
            nodes,
            common_ranges,
            output_ranges,
            rows,
        )
        payload["wide_file"] = (
            str(self._pps_output_folder(run) / "aligned_acceleration.csv")
            if self.pps_write_wide
            else None
        )
        self._write_manifest(run, payload)
        return payload

    def _write_aligned_outputs(self, run, target_nodes, nodes, output_ranges, start_us, rate):
        folder = self._pps_output_folder(run)
        date_text = self._capture_date_text(start_us)
        states = {}
        try:
            for node in target_nodes:
                source = self._pps_source_path(node, run)
                output = folder / f"sensor{node}" / date_text / self.pps_capture_name
                output.parent.mkdir(parents=True, exist_ok=True)
                target = output.open("w", newline="", encoding="utf-8")
                writer = csv.writer(target)
                writer.writerow(["datetime", "ax", "ay", "az"])
                rows = self._iter_pps_rows(source)
                current = self._advance_to(rows, output_ranges[0][0]) if output_ranges else None
                states[node] = {
                    "target": target,
                    "writer": writer,
                    "rows": rows,
                    "current": current,
                }
                nodes[str(node)]["output_file"] = str(output)
            for first, last in output_ranges:
                for index in range(first, last + 1):
                    stamp = self._sync_text(start_us, rate, index)
                    for node in target_nodes:
                        state = states[node]
                        current = state["current"]
                        while current is not None and current[0] < index:
                            current = next(state["rows"], None)
                            state["current"] = current
                        if current is not None and current[0] == index:
                            writer = state["writer"]
                            writer.writerow(
                                [stamp, current[1]["ax"], current[1]["ay"], current[1]["az"]]
                            )
                            state["current"] = next(state["rows"], None)
                        elif self.pps_gap_policy == "union":
                            state["writer"].writerow([stamp, "", "", ""])
                        else:
                            raise ValueError(
                                f"节点{node}缺少公共逻辑序号{index}，无法生成对齐文件"
                            )
            for node in target_nodes:
                nodes[str(node)]["output_rows"] = self._count_ranges(output_ranges)
        finally:
            for state in states.values():
                state["target"].close()
                state["rows"].close()
        if self.pps_write_wide:
            self._write_wide_output(folder, target_nodes, date_text)

    def _write_wide_output(self, folder, target_nodes, date_text):
        aligned = folder / "aligned_acceleration.csv"
        streams = []
        try:
            for node in target_nodes:
                path = folder / f"sensor{node}" / date_text / self.pps_capture_name
                stream = path.open(newline="", encoding="utf-8")
                streams.append((node, stream, csv.DictReader(stream)))
            with aligned.open("w", newline="", encoding="utf-8") as target:
                writer = csv.writer(target)
                header = ["datetime"]
                for node in target_nodes:
                    header.extend(
                        [f"sensor{node}_ax", f"sensor{node}_ay", f"sensor{node}_az"]
                    )
                writer.writerow(header)
                for item in streams[0][2]:
                    row = [item["datetime"]]
                    row.extend([item["ax"], item["ay"], item["az"]])
                    for _, _, reader in streams[1:]:
                        other = next(reader)
                        row.extend([other["ax"], other["ay"], other["az"]])
                    writer.writerow(row)
        finally:
            for _, stream, _ in streams:
                stream.close()

    def close(self):
        for key in list(self.pending):
            self._flush(key, force=True)
        for run in list(self.runs):
            self.finalize_run(run, complete=False)
        for sample_file, packet_file, _, _ in self.files.values():
            sample_file.close()
            packet_file.close()
        for pps_file, _ in self.pps_files.values():
            pps_file.close()
        self.save_report()
        self.files.clear()
        self.pps_files.clear()
        self.pending.clear()

    def save_report(self):
        if self.stats:
            self.root.mkdir(parents=True, exist_ok=True)
            report = {}
            totals = {
                "packets": 0,
                "samples": 0,
                "duplicates": 0,
                "unresolved_packet_gaps": 0,
                "latency_count": 0,
                "latency_within_10s": 0,
                "max_latency_ms": 0.0,
            }
            for (node, run), stats in self.stats.items():
                item = dict(stats, pending_packets=len(self.pending.get((node, run), {})))
                expected_packets = item["packets"] + item.get("unresolved_packet_gaps", 0)
                received_attempts = item["packets"] + item["duplicates"]
                item["arrival_rate"] = (
                    item["packets"] / expected_packets if expected_packets else 1.0
                )
                item["retransmission_rate"] = (
                    item["duplicates"] / received_attempts if received_attempts else 0.0
                )
                item["final_missing_rate"] = (
                    item.get("unresolved_packet_gaps", 0) / expected_packets
                    if expected_packets
                    else 0.0
                )
                item["within_10s_rate"] = (
                    item["latency_within_10s"] / item["latency_count"]
                    if item["latency_count"]
                    else None
                )
                report[f"{node}:{run}"] = item
                for key in totals:
                    if key == "max_latency_ms":
                        totals[key] = max(totals[key], item[key])
                    else:
                        totals[key] += item.get(key, 0)
            expected_packets = totals["packets"] + totals["unresolved_packet_gaps"]
            received_attempts = totals["packets"] + totals["duplicates"]
            report["_overall"] = dict(
                totals,
                nodes=len(self.stats),
                arrival_rate=(totals["packets"] / expected_packets if expected_packets else 1.0),
                retransmission_rate=(totals["duplicates"] / received_attempts if received_attempts else 0.0),
                final_missing_rate=(totals["unresolved_packet_gaps"] / expected_packets if expected_packets else 0.0),
                within_10s_rate=(totals["latency_within_10s"] / totals["latency_count"] if totals["latency_count"] else None),
            )
            if self.pps_results:
                report["_pps_sync"] = {str(run): item for run, item in self.pps_results.items()}
            (self.root / "capture_report.json").write_text(
                json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8"
            )
