"""The clock of NVE's hourly production files.

NVE's files carry Norwegian winter time all year: UTC+1, with no summer time. Every day has
24 rows, a spring-forward day still has a 02:00 row and an autumn day has a single 02:00 row.
That rules out local (Europe/Oslo) time, and for years it was read as proof of UTC. It is not:
a fixed UTC+1 clock looks exactly the same in the file.

What settles it is a second clock. Lutelandet's own readings, whose times carry explicit
offsets, match NVE only when NVE is moved back exactly 60 minutes (correlation 0.99999 at
60 minutes, 0.9994 at 55 or 65), in every year, summer and winter. Raggovidda's park meters
say the same for both phases (0.9994 at one hour, 0.93 at zero, 2025).

So a file hour H is the hour that starts at H - 1 in UTC. Both import paths go through here.
"""

from __future__ import annotations

from datetime import timedelta, timezone

import pandas as pd

# Fixed offset, never "Europe/Oslo": the files do not follow summer time.
NVE_FILE_TZ = timezone(timedelta(hours=1))


def nve_file_stamp_to_utc(value) -> pd.Timestamp:
    """A timestamp from an NVE file as a UTC timestamp.

    A naive stamp is on the file's clock (UTC+1). A stamp that already carries an offset is
    trusted and only converted.
    """
    stamp = pd.to_datetime(value)
    if stamp.tzinfo is None:
        stamp = stamp.tz_localize(NVE_FILE_TZ)
    return stamp.tz_convert("UTC")
