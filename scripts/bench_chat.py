#!/usr/bin/env python3
"""Concurrent-connection load test for im-server.

Spins up N asyncio TCP connections, logs each one in, then drives each
connection at a fixed message rate for `duration` seconds and measures
send -> "sent"-ack latency.  Intended to produce the numbers quoted in
docs/benchmarks.md (5000-conn steady-state, avg < 5 ms, RSS < 200 MB).

Usage (defaults match the resume's claim):

    ulimit -n 20000                         # room for 5000 fds + margin
    python3 scripts/bench_chat.py \\
        --users 5000 \\
        --duration 60 \\
        --chat-rate 0.2 \\
        --payload-size 64

`bench_XXXXX` usernames line up with sql/seed_bench.sql.  When im-server
runs without MySQL configured, AuthHandler's `!db_` branch accepts any
login and hands back a deterministic hash-based uid, so seeding is only
required for production-equivalent runs.
"""
from __future__ import annotations

import argparse
import asyncio
import os
import random
import signal
import statistics
import struct
import sys
import time
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

# ---- protobuf + wire-format helpers mirror scripts/smoke_chat.py ----------

_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

import im_message_pb2 as pb  # noqa: E402

HEADER = ">IHI"           # totalLen u32, msgType u16, seqId u32  (all BE)
HEADER_LEN = 10

MT_LOGIN_REQ    = 1
MT_LOGIN_RSP    = 2
MT_SINGLE_CHAT  = 10
MT_MSG_ACK      = 20


def frame(msg_type: int, seq: int, body: bytes) -> bytes:
    """Prefix the 10-byte header used by src/codec/codec.cpp."""
    total = HEADER_LEN + len(body)
    return struct.pack(HEADER, total, msg_type, seq) + body


# ---- per-connection state -------------------------------------------------

@dataclass
class ConnStats:
    idx: int = 0
    uid: int = 0
    login_ok: bool = False
    # Map client_msg_id -> monotonic send-time (seconds).  Removed on ack.
    inflight: Dict[str, float] = field(default_factory=dict)
    sent_count: int = 0       # SINGLE_CHAT frames we emitted
    ack_count: int = 0        # "sent"/"stored" acks we observed
    push_count: int = 0       # SINGLE_CHAT pushes we received
    err_count: int = 0        # I/O / decode errors on this conn


@dataclass
class GlobalStats:
    conn_success: int = 0
    conn_fail: int = 0
    login_success: int = 0
    login_fail: int = 0
    # All send->sent-ack RTT samples, in milliseconds.
    rtts_ms: List[float] = field(default_factory=list)


# ---- protocol plumbing ----------------------------------------------------

async def recv_frame(reader: asyncio.StreamReader) -> Tuple[int, int, bytes]:
    """Read one framed message.  Raises IncompleteReadError on EOF."""
    hdr = await reader.readexactly(HEADER_LEN)
    total, mt, seq = struct.unpack(HEADER, hdr)
    body_len = total - HEADER_LEN
    body = await reader.readexactly(body_len) if body_len else b""
    return mt, seq, body


async def do_login(reader: asyncio.StreamReader,
                   writer: asyncio.StreamWriter,
                   username: str,
                   password: str = "pwd",
                   timeout: float = 10.0) -> Optional[int]:
    """Send LoginReq, wait for LoginRsp, return uid (or None on failure)."""
    req = pb.LoginReq(username=username, password=password, device_type="bench")
    writer.write(frame(MT_LOGIN_REQ, 1, req.SerializeToString()))
    await writer.drain()
    try:
        mt, _seq, body = await asyncio.wait_for(recv_frame(reader), timeout)
    except (asyncio.TimeoutError, asyncio.IncompleteReadError):
        return None
    if mt != MT_LOGIN_RSP:
        return None
    rsp = pb.LoginRsp()
    rsp.ParseFromString(body)
    return rsp.uid if rsp.success else None


def encode_single_chat(from_uid: int, to_uid: int,
                       client_msg_id: str, content: bytes,
                       seq: int) -> bytes:
    """Wire frame for one outgoing SINGLE_CHAT request."""
    m = pb.SingleChatMsg(
        from_uid=from_uid, to_uid=to_uid,
        content=content.decode("ascii", errors="replace"),
        content_type=1, client_msg_id=client_msg_id)
    return frame(MT_SINGLE_CHAT, seq, m.SerializeToString())


def encode_delivered_ack(from_uid: int, msg_id: int, seq: int) -> bytes:
    """The ack that tells server 'I got your push, stop retrying'."""
    ack = pb.MsgAck(msg_id=msg_id, from_uid=from_uid, status="delivered")
    return frame(MT_MSG_ACK, seq, ack.SerializeToString())


# ---- per-connection reader loop -------------------------------------------

async def reader_loop(reader: asyncio.StreamReader,
                      writer: asyncio.StreamWriter,
                      cs: ConnStats,
                      gs: GlobalStats,
                      stop: asyncio.Event) -> None:
    """Consume inbound frames until EOF / shutdown.

    Two frame shapes we care about:
      * MSG_ACK status="sent"/"stored" -> matches inflight by client_msg_id
        and records RTT; "failed" / "read" statuses are ignored for
        latency stats.
      * SINGLE_CHAT push               -> auto-emit a `delivered` ack so
        the server's RetryTracker immediately drops the entry and the
        bench doesn't drift into the retry regime.
    """
    seq = 10_000
    while not stop.is_set():
        try:
            mt, _s, body = await recv_frame(reader)
        except (asyncio.IncompleteReadError, ConnectionResetError):
            return
        except Exception:
            cs.err_count += 1
            return

        if mt == MT_MSG_ACK:
            ack = pb.MsgAck()
            try:
                ack.ParseFromString(body)
            except Exception:
                cs.err_count += 1
                continue
            if ack.status in ("sent", "stored"):
                t0 = cs.inflight.pop(ack.client_msg_id, None)
                if t0 is not None:
                    gs.rtts_ms.append((time.monotonic() - t0) * 1000.0)
                    cs.ack_count += 1
            # "failed"/"read"/other: ignore for latency stats.

        elif mt == MT_SINGLE_CHAT:
            push = pb.SingleChatMsg()
            try:
                push.ParseFromString(body)
            except Exception:
                cs.err_count += 1
                continue
            cs.push_count += 1
            seq += 1
            writer.write(encode_delivered_ack(cs.uid, push.msg_id, seq))
            try:
                await writer.drain()
            except ConnectionResetError:
                return
        # Any other type (MSG_READ, PULL_OFFLINE_RSP, …) is irrelevant
        # to the steady-state load profile.


# ---- per-connection lifecycle ---------------------------------------------

async def connection_task(cs: ConnStats,
                          host: str,
                          port: int,
                          gs: GlobalStats,
                          uids: List[int],
                          payload: bytes,
                          chat_rate: float,
                          duration: float,
                          start_barrier: asyncio.Event,
                          stop: asyncio.Event) -> None:
    """Open one conn, log in (and publish uid to `uids`), then drive
    at `chat_rate` msgs/sec until `duration` elapses."""
    username = f"bench_{cs.idx:05d}"
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port), timeout=10.0)
    except Exception:
        gs.conn_fail += 1
        return
    gs.conn_success += 1

    uid = await do_login(reader, writer, username)
    if uid is None:
        gs.login_fail += 1
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass
        return
    cs.uid = uid
    cs.login_ok = True
    uids.append(uid)
    gs.login_success += 1

    # Wait for the global "start steady-state" barrier so RTT samples only
    # cover the stable-N-conns regime, not the connection-churn ramp-up.
    await start_barrier.wait()

    # Stagger each conn's first send by a random fraction of the interval
    # so sends don't synchronize onto the same millisecond.
    interval = 1.0 / chat_rate if chat_rate > 0 else 0.0
    if interval > 0:
        await asyncio.sleep(random.uniform(0, interval))

    reader_fut = asyncio.create_task(reader_loop(reader, writer, cs, gs, stop))

    seq = 100_000
    t_end = time.monotonic() + duration
    try:
        while not stop.is_set() and time.monotonic() < t_end:
            # Pick any peer that isn't me.
            peer_uid = 0
            if uids:
                for _ in range(4):
                    cand = random.choice(uids)
                    if cand != cs.uid:
                        peer_uid = cand
                        break
                if peer_uid == 0:
                    peer_uid = uids[0]
            if peer_uid and peer_uid != cs.uid:
                cmid = f"b{cs.idx}-{cs.sent_count}"
                buf = encode_single_chat(cs.uid, peer_uid, cmid, payload, seq)
                cs.inflight[cmid] = time.monotonic()
                cs.sent_count += 1
                seq += 1
                writer.write(buf)
                try:
                    await writer.drain()
                except ConnectionResetError:
                    break
            if interval > 0:
                await asyncio.sleep(interval)
            else:
                await asyncio.sleep(0.001)  # 1ms keeps us cooperative
    finally:
        # Small drain window so trailing acks still register before we
        # tear the socket down.
        await asyncio.sleep(0.5)
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass
        reader_fut.cancel()
        try:
            await reader_fut
        except (asyncio.CancelledError, Exception):
            pass


# ---- orchestrator ---------------------------------------------------------

async def run(args: argparse.Namespace) -> int:
    host, port = args.host, args.port
    gs = GlobalStats()
    stop = asyncio.Event()
    start_barrier = asyncio.Event()

    # Ctrl-C and SIGTERM both trigger a graceful shutdown of every conn.
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:
            pass  # Windows — rely on KeyboardInterrupt

    payload = (b"x" * args.payload_size)[:args.payload_size]
    uids: List[int] = []
    conn_stats: List[ConnStats] = [ConnStats(idx=i)
                                   for i in range(1, args.users + 1)]

    # Fire all connect+login tasks, staggered in small batches so the SYN
    # flood doesn't clobber the listener's accept queue on a laptop.
    BATCH = args.connect_batch
    tasks: List[asyncio.Task] = []
    print(f"opening {args.users} conns to {host}:{port} ...", flush=True)
    t_connect_start = time.monotonic()
    for cs in conn_stats:
        tasks.append(asyncio.create_task(connection_task(
            cs, host, port, gs, uids, payload, args.chat_rate,
            args.duration, start_barrier, stop)))
        if cs.idx % BATCH == 0:
            await asyncio.sleep(args.connect_pause)

    # Wait until every connection has either logged in or failed.
    while (gs.login_success + gs.login_fail + gs.conn_fail) < args.users:
        await asyncio.sleep(0.25)

    connect_elapsed = time.monotonic() - t_connect_start
    print(f"  connect+login: ok={gs.login_success} "
          f"conn_fail={gs.conn_fail} login_fail={gs.login_fail} "
          f"elapsed={connect_elapsed:.1f}s", flush=True)

    if gs.login_success == 0:
        print("ERROR: no connections logged in; aborting.", file=sys.stderr)
        stop.set()
        await asyncio.gather(*tasks, return_exceptions=True)
        return 2

    print(f"  steady-state begin: peers={len(uids)} "
          f"duration={args.duration:.0f}s "
          f"chat_rate={args.chat_rate}/s "
          f"payload={args.payload_size}B", flush=True)
    t_steady_start = time.monotonic()
    start_barrier.set()

    # Periodic progress ticker.
    async def progress():
        while not stop.is_set() and time.monotonic() < t_steady_start + args.duration:
            await asyncio.sleep(5)
            elapsed = time.monotonic() - t_steady_start
            qps = len(gs.rtts_ms) / elapsed if elapsed > 0 else 0.0
            print(f"    t={elapsed:4.0f}s  sent_ack={len(gs.rtts_ms):>6}  "
                  f"qps={qps:7.1f}", flush=True)

    progress_task = asyncio.create_task(progress())

    # Let every task finish (connection_task owns the duration check).
    try:
        await asyncio.wait_for(
            asyncio.gather(*tasks, return_exceptions=True),
            timeout=args.duration + args.warmup + 60)
    except asyncio.TimeoutError:
        stop.set()
        await asyncio.gather(*tasks, return_exceptions=True)

    progress_task.cancel()
    try:
        await progress_task
    except Exception:
        pass

    # ---- final report ------------------------------------------------------
    elapsed = time.monotonic() - t_steady_start
    rtts = sorted(gs.rtts_ms)
    n = len(rtts)

    def pct(p: float) -> float:
        if not rtts:
            return 0.0
        k = max(0, min(n - 1, int(round((p / 100.0) * (n - 1)))))
        return rtts[k]

    total_sent = sum(cs.sent_count for cs in conn_stats)
    total_pushes = sum(cs.push_count for cs in conn_stats)
    total_errs = sum(cs.err_count for cs in conn_stats)

    print()
    print("=" * 60)
    print("  im-server bench result")
    print("=" * 60)
    print(f"  target:         {host}:{port}")
    print(f"  connections:    {args.users} requested, "
          f"{gs.login_success} logged in "
          f"(conn_fail={gs.conn_fail}, login_fail={gs.login_fail})")
    print(f"  steady-state:   {elapsed:.1f}s, "
          f"chat_rate={args.chat_rate}/s/conn, "
          f"payload={args.payload_size}B")
    print(f"  sent:           {total_sent} chat frames")
    if total_sent:
        print(f"  ack-matched:    {n} ({100.0 * n / total_sent:.1f}%)")
    else:
        print(f"  ack-matched:    0")
    print(f"  pushes rcvd:    {total_pushes}")
    print(f"  io/decode errs: {total_errs}")
    if elapsed > 0:
        print(f"  ack throughput: {n / elapsed:.1f} msgs/s")
    else:
        print(f"  ack throughput: n/a")
    print(f"  RTT (send -> sent-ack), ms:")
    if rtts:
        print(f"    avg  = {statistics.fmean(rtts):7.3f}")
        print(f"    p50  = {pct(50):7.3f}")
        print(f"    p95  = {pct(95):7.3f}")
        print(f"    p99  = {pct(99):7.3f}")
        print(f"    max  = {rtts[-1]:7.3f}")
    else:
        print("    (no samples — login failed or server unreachable)")

    # Exit code 0 on a clean run with real samples; 2 otherwise so a CI
    # wrapper can flag it.
    return 0 if rtts else 2


# ---- entry point ----------------------------------------------------------

def parse_args(argv: List[str]) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="asyncio load test for im-server")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=18080)
    p.add_argument("--users", type=int, default=5000,
                   help="concurrent logged-in conns (default 5000)")
    p.add_argument("--duration", type=float, default=60.0,
                   help="steady-state duration in seconds (default 60)")
    p.add_argument("--warmup", type=float, default=2.0,
                   help="slack time for stragglers to finish (default 2s)")
    p.add_argument("--chat-rate", type=float, default=0.2,
                   help="messages per second per connection (default 0.2)")
    p.add_argument("--payload-size", type=int, default=64,
                   help="content bytes per SINGLE_CHAT (default 64)")
    p.add_argument("--connect-batch", type=int, default=200,
                   help="how many connects to fire before pausing "
                        "(default 200)")
    p.add_argument("--connect-pause", type=float, default=0.02,
                   help="pause after each batch, seconds (default 0.02)")
    return p.parse_args(argv)


def main() -> None:
    args = parse_args(sys.argv[1:])
    # Heads-up: on Linux the default soft nofile limit (1024) won't
    # accept 5000 connections.  We don't bump it for the user — exit
    # loudly if the caller forgot.
    try:
        import resource
        soft, _hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        needed = args.users + 256
        if soft < needed:
            print(f"ERROR: RLIMIT_NOFILE soft={soft} < {needed}. "
                  f"Run `ulimit -n {max(needed, 20000)}` first.",
                  file=sys.stderr)
            sys.exit(3)
    except Exception:
        pass
    sys.exit(asyncio.run(run(args)))


if __name__ == "__main__":
    main()
