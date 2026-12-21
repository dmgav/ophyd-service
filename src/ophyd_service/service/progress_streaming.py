"""
Streaming of device progress (watcher) updates. The messages have the same format as the
``device_progress`` messages published by Queue Server (``WatcherStreamManager`` in
``bluesky_queueserver.manager.plan_monitoring``)::

    {"time": <timestamp>, "msg": {"device_progress": {"name": ..., "current": ..., "initial": ...,
        "target": ..., "unit": ..., "precision": ..., "fraction": ..., "time_elapsed": ...,
        "time_remaining": ..., "done": ...}}}

    {"time": <timestamp>, "msg": {"device_progress": {"completed": true}}}
"""

import logging
import threading
import time as ttime

logger = logging.getLogger(__name__)

_device_progress_key = "device_progress"


def _to_json_safe(value):
    """
    Coerce a value to a JSON-serializable type. Returns ``None`` for values
    that cannot be represented as a number or string.
    """
    if value is None:
        return None
    if isinstance(value, (int, float, bool, str)):
        return value
    try:
        return float(value)
    except (TypeError, ValueError):
        return str(value)


def format_device_progress_msg(payload):
    """
    Wrap the payload in the message, e.g. ``{"time": <timestamp>, "msg": {"device_progress": payload}}``.
    """
    return {"time": ttime.time(), "msg": {_device_progress_key: payload}}


class StatusProgressStreamer:
    """
    Registers watcher callbacks on status objects and passes formatted ``device_progress`` messages
    to ``send``. Non-final updates are throttled per status object. The final update
    (the status reached its target or is done) is never throttled.

    Parameters
    ----------
    send: callable
        Function that accepts a formatted message. May be called from any thread.
    min_update_period: float
        Minimum interval in seconds between updates for a single status object.
    """

    def __init__(self, send, *, min_update_period=0.2):
        self._send = send
        self._min_update_period = min_update_period
        self._lock = threading.Lock()
        self._status_counter = 0
        self._n_watched = 0
        self._closed = False

    @property
    def n_watched(self):
        """
        The number of status objects with registered watchers.
        """
        return self._n_watched

    def watch(self, status):
        """
        Register the watcher callback if the status object supports ``watch()``.
        Returns ``True`` if the callback is registered.
        """
        if not callable(getattr(status, "watch", None)) or getattr(status, "done", False):
            return False
        with self._lock:
            self._status_counter += 1
            label = self._status_counter
            self._n_watched += 1
        try:
            status.watch(self._make_callback(status, label))
        except Exception:
            logger.debug("Status object does not support watch(): %r", status, exc_info=True)
            with self._lock:
                self._n_watched -= 1
            return False
        return True

    def close(self):
        """
        Send the completion message if any status object was watched. Updates received
        after the streamer is closed are ignored.
        """
        with self._lock:
            if self._closed:
                return
            if self._n_watched:
                self._send_msg({"completed": True})
            self._closed = True

    def _send_msg(self, payload):
        # 'send' must not block, since it is called while the lock is held
        try:
            self._send(format_device_progress_msg(payload))
        except Exception:
            logger.debug("Failed to send progress update", exc_info=True)

    def _make_callback(self, status_obj, label):
        last_sent = {"time": 0}

        def _cb(
            *,
            name=None,
            current=None,
            initial=None,
            target=None,
            unit=None,
            precision=None,
            fraction=None,
            time_elapsed=None,
            time_remaining=None,
            **kwargs,
        ):
            now = ttime.time()
            done = getattr(status_obj, "done", False)

            # Ophyd status objects emit the last update with ``current == target`` before ``done``
            #   is set and report ``fraction`` as the fraction remaining (0 when the target is reached).
            at_target = (fraction is not None and fraction <= 0) or (
                current is not None and target is not None and current == target
            )
            is_final = bool(done) or bool(at_target)

            if not is_final and (now - last_sent["time"]) < self._min_update_period:
                return
            last_sent["time"] = now

            payload = {
                "name": name if name is not None else f"Status {label}",
                "current": _to_json_safe(current),
                "initial": _to_json_safe(initial),
                "target": _to_json_safe(target),
                "unit": unit,
                "precision": _to_json_safe(precision),
                "fraction": _to_json_safe(fraction),
                "time_elapsed": _to_json_safe(time_elapsed),
                "time_remaining": _to_json_safe(time_remaining),
                "done": is_final,
            }
            with self._lock:
                if not self._closed:
                    self._send_msg(payload)

        return _cb
