"""Opus и расширения заголовка из routerRtpCapabilities голосового сервера. Порт caps.js."""

from __future__ import annotations

URI_MID = "urn:ietf:params:rtp-hdrext:sdes:mid"
URI_LEVEL = "urn:ietf:params:rtp-hdrext:ssrc-audio-level"

OPUS_SEND_PARAMETERS = {"minptime": 10, "useinbandfec": 1, "usedtx": 1, "sprop-stereo": 1, "stereo": 1}


class Opus:
    def __init__(self, codec, mid_ext, level_ext):
        self.codec = codec
        self.pt = codec["preferredPayloadType"]
        self.mid_ext = mid_ext
        self.level_ext = level_ext
        self.mid_id = mid_ext["preferredId"]
        self.level_id = level_ext["preferredId"]


def opus_from_caps(caps: dict) -> Opus:
    codec = next((c for c in caps.get("codecs", []) if str(c.get("mimeType", "")).lower() == "audio/opus"), None)
    if codec is None:
        raise RuntimeError("voice server does not offer the Opus codec")
    exts = caps.get("headerExtensions", [])

    def ext(uri):
        return next((e for e in exts if e.get("kind") == "audio" and e.get("uri") == uri), None)

    mid_ext, level_ext = ext(URI_MID), ext(URI_LEVEL)
    if not mid_ext or not level_ext:
        raise RuntimeError("voice server does not offer the mid / ssrc-audio-level RTP extensions")
    return Opus(codec, mid_ext, level_ext)


def recv_capabilities(opus: Opus) -> dict:
    return {"codecs": [{**opus.codec, "rtcpFeedback": []}], "headerExtensions": [opus.mid_ext, opus.level_ext]}


def produce_rtp_parameters(opus: Opus, ssrc: int, cname: str, mid: str = "0", parameters=None) -> dict:
    return {
        "mid": mid,
        "codecs": [
            {
                "mimeType": "audio/opus",
                "payloadType": opus.pt,
                "clockRate": 48000,
                "channels": 2,
                "parameters": dict(parameters or OPUS_SEND_PARAMETERS),
                "rtcpFeedback": [],
            }
        ],
        "headerExtensions": [
            {"uri": URI_MID, "id": opus.mid_id, "encrypt": False, "parameters": {}},
            {"uri": URI_LEVEL, "id": opus.level_id, "encrypt": False, "parameters": {}},
        ],
        "encodings": [{"ssrc": ssrc}],
        "rtcp": {"cname": cname, "reducedSize": True},
    }
