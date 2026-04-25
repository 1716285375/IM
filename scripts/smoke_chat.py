#!/usr/bin/env python3
"""End-to-end smoke test for ChatHandler + OfflineHandler.

Protocol (matches src/codec/codec.cpp):
    frame = [totalLen u32 big][msgType u16 big][seqId u32 big][body bytes]
    totalLen includes the 10-byte header.

Body payloads are protobuf-serialized im::* messages (see proto/im_message.proto
and scripts/im_message_pb2.py). Regenerate the Python bindings with:

    protoc --python_out=scripts -Iproto proto/im_message.proto

Run:  python3 scripts/smoke_chat.py [host] [port]
"""
from __future__ import annotations

import os
import socket
import struct
import sys
import time

# Ensure the generated module is importable from the repo root or scripts/.
_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

import im_message_pb2 as pb  # noqa: E402


HEADER = ">IHI"  # totalLen u32, msgType u16, seqId u32
HEADER_LEN = 10

# Message types (mirrors enum MsgType in proto/im_message.proto)
MT_LOGIN_REQ        = 1
MT_LOGIN_RSP        = 2
MT_SINGLE_CHAT      = 10
MT_MSG_ACK          = 20
MT_MSG_READ         = 21
MT_PULL_OFFLINE_REQ = 30
MT_PULL_OFFLINE_RSP = 31


def frame(msg_type: int, seq_id: int, body: bytes) -> bytes:
    total = HEADER_LEN + len(body)
    return struct.pack(HEADER, total, msg_type, seq_id) + body


def recv_exact(sock: socket.socket, n: int) -> bytes:
    buf = b""
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ConnectionError("peer closed")
        buf += chunk
    return buf


def recv_one(sock: socket.socket, timeout: float = 2.0):
    sock.settimeout(timeout)
    hdr = recv_exact(sock, HEADER_LEN)
    total, msg_type, seq_id = struct.unpack(HEADER, hdr)
    body = recv_exact(sock, total - HEADER_LEN) if total > HEADER_LEN else b""
    return msg_type, seq_id, body


def connect(host: str, port: int) -> socket.socket:
    s = socket.create_connection((host, port))
    s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    return s


def login(sock: socket.socket, username: str, password: str, seq: int = 1):
    req = pb.LoginReq(username=username, password=password, device_type="smoke")
    sock.sendall(frame(MT_LOGIN_REQ, seq, req.SerializeToString()))
    mt, _sq, resp = recv_one(sock)
    assert mt == MT_LOGIN_RSP, f"expected LoginRsp ({MT_LOGIN_RSP}), got {mt}"
    rsp = pb.LoginRsp()
    rsp.ParseFromString(resp)
    return rsp.success, rsp.uid


def single_chat(sock, to_uid, text, seq=2):
    msg = pb.SingleChatMsg(
        to_uid=to_uid,
        content=text,
        content_type=1,
        client_msg_id=f"client-msg-{seq}",
    )
    sock.sendall(frame(MT_SINGLE_CHAT, seq, msg.SerializeToString()))


def pull_offline(sock, uid: int, seq=9):
    req = pb.PullOfflineReq(uid=uid)
    sock.sendall(frame(MT_PULL_OFFLINE_REQ, seq, req.SerializeToString()))


def mark_read(sock, msg_id: int, from_uid: int, seq=600):
    """Tell the server that this user has read `msg_id` sent by `from_uid`."""
    req = pb.MsgRead(msg_id=msg_id, from_uid=from_uid)
    sock.sendall(frame(MT_MSG_READ, seq, req.SerializeToString()))


def send_delivered_ack(sock, msg_id: int, from_uid: int, seq=700):
    """Tell the server we got a SINGLE_CHAT push — stops server-side retry."""
    ack = pb.MsgAck(msg_id=msg_id, from_uid=from_uid, status="delivered")
    sock.sendall(frame(MT_MSG_ACK, seq, ack.SerializeToString()))


def drain_for(sock, duration=1.0, auto_deliver_ack=True):
    """Read all frames arriving in the next `duration` seconds; decode bodies.

    When `auto_deliver_ack` is True (the default), every incoming SINGLE_CHAT
    push is automatically acknowledged back to the server with
    status="delivered" so the RetryTracker stops resending it. Tests that
    want to observe the retry path itself pass auto_deliver_ack=False.
    """
    frames = []
    deadline = time.monotonic() + duration
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        try:
            mt, sq, body = recv_one(sock, timeout=remaining)
            frames.append((mt, sq, body))
            if auto_deliver_ack and mt == MT_SINGLE_CHAT:
                m = pb.SingleChatMsg()
                m.ParseFromString(body)
                if m.msg_id:
                    send_delivered_ack(sock, m.msg_id, m.from_uid)
        except (socket.timeout, ConnectionError):
            break
    return frames


def decode_ack(body: bytes) -> pb.MsgAck:
    ack = pb.MsgAck()
    ack.ParseFromString(body)
    return ack


def decode_single(body: bytes) -> pb.SingleChatMsg:
    m = pb.SingleChatMsg()
    m.ParseFromString(body)
    return m


def decode_offline(body: bytes) -> pb.PullOfflineRsp:
    rsp = pb.PullOfflineRsp()
    rsp.ParseFromString(body)
    return rsp


def main(host: str, port: int) -> int:
    print(f"Connecting to {host}:{port}")

    # ---- Test 1: online single chat ----
    print("\n[Test 1] A -> B while both online")
    a = connect(host, port)
    b = connect(host, port)
    try:
        ok_a, uid_a = login(a, "alice", "pwd", 1)
        ok_b, uid_b = login(b, "bob",   "pwd", 1)
        print(f"  alice login ok={ok_a} uid={uid_a}")
        print(f"  bob   login ok={ok_b} uid={uid_b}")
        if not (ok_a and ok_b):
            print("  FAIL: login failed")
            return 1

        # Drain any offline messages queued from prior runs so we get a clean
        # view of the test sends.
        drain_for(a, 0.3)
        drain_for(b, 0.3)

        single_chat(a, uid_b, "hi bob from alice", seq=100)
        a_frames = drain_for(a, 0.5)
        b_frames = drain_for(b, 0.5)

        print(f"  A received: {[(mt, sq) for mt, sq, _ in a_frames]}")
        print(f"  B received: {[(mt, sq) for mt, sq, _ in b_frames]}")

        delivered_live = False
        for mt, _sq, body in b_frames:
            if mt == MT_SINGLE_CHAT:
                m = decode_single(body)
                if m.content == "hi bob from alice":
                    delivered_live = True
                    break

        got_ack = False
        for mt, _sq, body in a_frames:
            if mt == MT_MSG_ACK:
                ack = decode_ack(body)
                if ack.status == "sent":
                    got_ack = True
                    break

        print(f"  delivered live: {delivered_live}, ack sent: {got_ack}")
        if not (delivered_live and got_ack):
            print("  FAIL: online single-chat path")
            return 2
    finally:
        a.close()
        b.close()

    # ---- Test 2: offline queueing + auto-flush on login ----
    print("\n[Test 2] A -> B while B offline, B logs in → auto-flush")
    a = connect(host, port)
    try:
        ok_a, uid_a = login(a, "alice", "pwd", 1)
        print(f"  alice login ok={ok_a} uid={uid_a}")
        drain_for(a, 0.3)

        # B is not connected
        single_chat(a, uid_b, "offline msg 1", seq=200)
        single_chat(a, uid_b, "offline msg 2", seq=201)
        a_frames = drain_for(a, 0.5)
        stored = 0
        for mt, _sq, body in a_frames:
            if mt == MT_MSG_ACK:
                ack = decode_ack(body)
                if ack.status == "stored":
                    stored += 1
        print(f"  A got {stored} stored-acks")
        if stored != 2:
            print("  FAIL: expected 2 stored acks")
            return 3
    finally:
        a.close()

    # Now log B back in — it should receive the queued messages immediately.
    b = connect(host, port)
    try:
        ok_b, uid_b2 = login(b, "bob", "pwd", 1)
        print(f"  bob login ok={ok_b} uid={uid_b2}")
        if uid_b2 != uid_b:
            print(f"  NOTE: uid changed ({uid_b}→{uid_b2}) — no-DB hash mode?")

        b_frames = drain_for(b, 1.0)
        print(f"  B received after login: {[(mt, sq) for mt, sq, _ in b_frames]}")

        pull_rsps = [body for mt, _sq, body in b_frames if mt == MT_PULL_OFFLINE_RSP]
        if not pull_rsps:
            print("  FAIL: no PullOfflineRsp after login")
            return 4

        rsp = decode_offline(pull_rsps[0])
        print(f"  offline flush: count={len(rsp.messages)}")
        for om in rsp.messages:
            kind = om.WhichOneof("payload") or "?"
            if kind == "single":
                print(f"    single from={om.single.from_uid} "
                      f"msg_id={om.single.msg_id} text={om.single.content!r}")
            elif kind == "group":
                print(f"    group from={om.group.from_uid} "
                      f"gid={om.group.group_id} text={om.group.content!r}")
        if len(rsp.messages) != 2:
            print("  FAIL: expected 2 queued entries")
            return 5
    finally:
        b.close()

    # ---- Test 3: explicit pull request ----
    print("\n[Test 3] explicit kPullOfflineReq on empty queue returns 0")
    c = connect(host, port)
    try:
        ok_c, uid_c = login(c, "carol", "pwd", 1)
        print(f"  carol login ok={ok_c} uid={uid_c}")
        # Drain the login-flush frames in case carol had leftovers.
        drain_for(c, 0.5)
        pull_offline(c, uid_c, seq=500)
        c_frames = drain_for(c, 0.5)
        print(f"  carol received: {[(mt, sq) for mt, sq, _ in c_frames]}")
        pulls = [body for mt, _sq, body in c_frames if mt == MT_PULL_OFFLINE_RSP]
        if not pulls:
            print("  FAIL: empty pull did not return PullOfflineRsp")
            return 6
        rsp = decode_offline(pulls[0])
        if len(rsp.messages) != 0:
            print(f"  FAIL: empty pull returned {len(rsp.messages)} messages")
            return 6
    finally:
        c.close()

    # ---- Test 4: read-receipt end-to-end ----
    # Alice sends a message to Bob. Bob marks it read. Alice gets a
    # MsgAck status="read" with reader_uid=Bob. Consumer writes a row
    # to t_message_read (DB check is out of scope for this python script
    # — we just validate the live-socket signal here).
    print("\n[Test 4] read receipts: A sends, B reads, A receives 'read' ack")
    a = connect(host, port)
    b = connect(host, port)
    try:
        ok_a, uid_a = login(a, "alice", "pwd", 1)
        ok_b, uid_b = login(b, "bob",   "pwd", 1)
        if not (ok_a and ok_b):
            print("  FAIL: login failed")
            return 7
        drain_for(a, 0.3)
        drain_for(b, 0.3)

        single_chat(a, uid_b, "read-this", seq=400)
        # Alice should see a "sent" ack with a server-assigned msg_id.
        a_frames = drain_for(a, 0.5)
        b_frames = drain_for(b, 0.5)

        sent_msg_id = 0
        for mt, _sq, body in a_frames:
            if mt == MT_MSG_ACK:
                ack = decode_ack(body)
                if ack.status == "sent":
                    sent_msg_id = ack.msg_id
                    break
        if sent_msg_id == 0:
            print(f"  FAIL: no 'sent' ack for test message; a_frames={[(mt,sq) for mt,sq,_ in a_frames]}")
            return 7
        print(f"  alice got 'sent' ack, msg_id={sent_msg_id}")

        # Bob received the push (same msg_id).  Confirm it.
        got_push = False
        for mt, _sq, body in b_frames:
            if mt == MT_SINGLE_CHAT:
                m = decode_single(body)
                if m.msg_id == sent_msg_id and m.content == "read-this":
                    got_push = True
                    break
        if not got_push:
            print("  FAIL: Bob never received the push")
            return 7

        # Bob marks it read.  Alice should receive a MsgAck status="read"
        # with reader_uid populated.
        mark_read(b, sent_msg_id, uid_a, seq=401)
        a_frames2 = drain_for(a, 1.0)
        got_read_ack = False
        for mt, _sq, body in a_frames2:
            if mt == MT_MSG_ACK:
                ack = decode_ack(body)
                if (ack.status == "read" and ack.msg_id == sent_msg_id
                        and ack.reader_uid == uid_b):
                    got_read_ack = True
                    break
        print(f"  alice got 'read' ack: {got_read_ack}")
        if not got_read_ack:
            print(f"  FAIL: alice never received read receipt; frames={[(mt,sq) for mt,sq,_ in a_frames2]}")
            return 7
    finally:
        a.close()
        b.close()

    print("\nALL TESTS PASSED")
    return 0


if __name__ == "__main__":
    h = sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1"
    p = int(sys.argv[2]) if len(sys.argv) > 2 else 18080
    sys.exit(main(h, p))
