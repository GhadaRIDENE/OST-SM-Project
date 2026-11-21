"""When does stage 2 raise an alert? No Kafka in here.

One alert per host and day (dataset time, days of 86,400 s): the alert goes out at the moment the host has
had unusual windows in MIN_HOURS different hours of that day. A single unusual hour is not enough; the
attacker host in the LANL data is unusual in 6-10 hours of every day, while one-off oddities are not.
Chosen with the validation/test numbers in batch/anomaly_a_train.py (2 hours: 609 alerts in 3 days, covering
25 of the 30 labelled attack host-hours; one alert per host-hour would be 6,169).
"""


class HostDayAlerter:
    def __init__(self, min_hours=2):
        self.min_hours = min_hours
        self.state = {}   # host -> {"day", "hours": set of hours, "best": highest score, "sent": bool}

    def add(self, host, window_start, score):
        """Register one unusual window. Returns {"hours", "score"} when an alert should go out, else None."""
        day, hour = window_start // 86400, window_start // 3600
        st = self.state.get(host)
        if st is None or st["day"] != day:
            st = self.state[host] = {"day": day, "hours": set(), "best": 0.0, "sent": False}
        st["hours"].add(hour)
        st["best"] = max(st["best"], score)
        if not st["sent"] and len(st["hours"]) >= self.min_hours:
            st["sent"] = True
            return {"hours": len(st["hours"]), "score": st["best"]}
        return None
