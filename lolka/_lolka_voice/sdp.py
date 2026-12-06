"""Remote SDP из ответов голосового сервера (SFU - ICE-lite). Порт sdp.js, отличие одно: o=lolka-voice."""

from __future__ import annotations

import re

from .caps import URI_LEVEL, URI_MID


def fmtp_string(parameters: dict) -> str:
    return ";".join(f"{k}={v}" for k, v in parameters.items())


def _udp_candidates(transport: dict) -> list:
    return [c for c in transport.get("iceCandidates", []) if str(c.get("protocol")).lower() == "udp"]


def _address(c: dict) -> str:
    return c.get("ip") or c.get("address")


def _connection_line(transport: dict) -> str:
    cands = _udp_candidates(transport)
    if not cands:
        raise RuntimeError("voice server returned no UDP ICE candidates")
    address = _address(cands[0])
    return f"c=IN {'IP6' if ':' in address else 'IP4'} {address}"


def _ice_lines(transport: dict) -> list:
    ice = transport["iceParameters"]
    lines = [f"a=ice-ufrag:{ice['usernameFragment']}", f"a=ice-pwd:{ice['password']}"]
    for c in _udp_candidates(transport):
        lines.append(f"a=candidate:{c['foundation']} 1 udp {c['priority']} {_address(c)} {c['port']} typ {c['type']}")
    lines += ["a=end-of-candidates", "a=ice-options:renomination"]
    return lines


def _fingerprint_line(transport: dict) -> str:
    fps = transport["dtlsParameters"]["fingerprints"]
    fp = next((f for f in fps if f["algorithm"] == "sha-256"), fps[0])
    return f"a=fingerprint:{fp['algorithm']} {fp['value']}"


def build_send_answer(transport: dict, opus, parameters: dict) -> str:
    lines = [
        "v=0",
        "o=lolka-voice 10000 1 IN IP4 0.0.0.0",
        "s=-",
        "t=0 0",
        "a=ice-lite",
        _fingerprint_line(transport),
        "a=msid-semantic: WMS *",
        "a=group:BUNDLE 0",
        f"m=audio 7 UDP/TLS/RTP/SAVPF {opus.pt}",
        _connection_line(transport),
        f"a=rtpmap:{opus.pt} opus/48000/2",
        f"a=fmtp:{opus.pt} {fmtp_string(parameters)}",
        f"a=extmap:{opus.mid_id} {URI_MID}",
        f"a=extmap:{opus.level_id} {URI_LEVEL}",
        "a=setup:passive",
        "a=mid:0",
        "a=recvonly",
        *_ice_lines(transport),
        "a=rtcp-mux",
        "a=rtcp-rsize",
    ]
    return "\r\n".join(lines) + "\r\n"


def build_recv_offer(transport: dict, sections: list, version: int) -> str:
    """sections: [{'consumer': dict, 'closed': bool}]; секции только добавляются, закрытая - `m=audio 0`."""
    mids = [s["consumer"]["rtpParameters"]["mid"] for s in sections if not s["closed"]]
    head = ["v=0", f"o=lolka-voice 10000 {version} IN IP4 0.0.0.0", "s=-", "t=0 0", "a=ice-lite", _fingerprint_line(transport), "a=msid-semantic: WMS *"]
    if mids:
        head.append(f"a=group:BUNDLE {' '.join(mids)}")
    blocks = []
    ice = transport["iceParameters"]
    for s in sections:
        consumer = s["consumer"]
        rp = consumer["rtpParameters"]
        codec = rp["codecs"][0]
        pt = codec["payloadType"]
        if s["closed"]:
            blocks.append(
                "\r\n".join(
                    [
                        f"m=audio 0 UDP/TLS/RTP/SAVPF {pt}",
                        "c=IN IP4 0.0.0.0",
                        f"a=rtpmap:{pt} opus/48000/2",
                        "a=inactive",
                        f"a=mid:{rp['mid']}",
                        f"a=ice-ufrag:{ice['usernameFragment']}",
                        f"a=ice-pwd:{ice['password']}",
                        "a=setup:actpass",
                        "a=rtcp-mux",
                    ]
                )
            )
            continue
        lines = [f"m=audio 7 UDP/TLS/RTP/SAVPF {pt}", _connection_line(transport), f"a=rtpmap:{pt} opus/48000/2"]
        if codec.get("parameters"):
            lines.append(f"a=fmtp:{pt} {fmtp_string(codec['parameters'])}")
        for e in rp.get("headerExtensions", []):
            lines.append(f"a=extmap:{e['id']} {e['uri']}")
        lines += ["a=setup:actpass", f"a=mid:{rp['mid']}", "a=sendonly", *_ice_lines(transport), "a=rtcp-mux", "a=rtcp-rsize"]
        lines.append(f"a=msid:{consumer['producerId']} {consumer['id']}")
        lines.append(f"a=ssrc:{rp['encodings'][0]['ssrc']} cname:{rp['rtcp']['cname']}")
        blocks.append("\r\n".join(lines))
    return "\r\n".join([*head, *blocks]) + "\r\n"


_FP = re.compile(r"a=fingerprint:(\S+) (\S+)")


def fingerprint_from_sdp(sdp: str) -> dict:
    m = _FP.search(sdp)
    if not m:
        raise RuntimeError("local SDP has no DTLS fingerprint")
    return {"algorithm": m.group(1).lower(), "value": m.group(2).upper()}
