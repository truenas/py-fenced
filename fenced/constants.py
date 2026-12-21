# WARNING: If you change these, you _MUST_ change
# the locations in the middleware code-base. These
# are used in that repo as well.
__all__ = ("FENCED_ALERT_FILE", "PID_FILE")

PID_FILE = "/var/run/middleware/fenced.pid"
FENCED_ALERT_FILE = "/data/sentinels/.fenced-alert"
