"""Strict five-field numeric cron, IANA zones and UTC durable due times.

No ticking minute scan. At most eight years per requested occurrence are considered;
nonexistent local times are skipped and repeated local times stay distinct.
"""
from datetime import datetime, timedelta, timezone
import re
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError


class Invalid(ValueError):
    pass


def _field(raw, lower, upper):
    values = set()
    for part in raw.split(','):
        match = re.fullmatch(r'(\*|\d{1,2}(?:-\d{1,2})?)(?:/(\d{1,2}))?', part)
        if not match:
            raise Invalid('CRON_INVALID')
        base, step = match.groups(); step = int(step or 1)
        if step < 1 or step > upper-lower+1:
            raise Invalid('CRON_INVALID')
        if base == '*':
            first, last = lower, upper
        elif '-' in base:
            first, last = map(int, base.split('-'))
        else:
            first = int(base); last = upper if '/' in part else first
        if not lower <= first <= last <= upper:
            raise Invalid('CRON_INVALID')
        values.update(range(first, last+1, step))
    return values


class Schedule:
    def __init__(self, expression='0 * * * *', zone='America/Sao_Paulo'):
        if not isinstance(expression, str) or len(expression) > 160 or len(expression.split()) != 5:
            raise Invalid('CRON_INVALID')
        self.expression = ' '.join(expression.split())
        self.raw = self.expression.split()
        self.minute, self.hour, self.day, self.month, self.weekday = [
            _field(raw, lo, hi) for raw, lo, hi in zip(self.raw, (0,0,1,1,0), (59,23,31,12,7))]
        self.weekday = {n % 7 for n in self.weekday}
        if not isinstance(zone, str) or not 1 <= len(zone) <= 80:
            raise Invalid('TIMEZONE_INVALID')
        try:
            self.zone = ZoneInfo(zone)
        except (ZoneInfoNotFoundError, ValueError):
            raise Invalid('TIMEZONE_INVALID') from None
        self.slots = sorted(h*60+m for h in self.hour for m in self.minute)
        # Conservative across midnight, independently of month/day restrictions.
        intervals = [b-a for a,b in zip(self.slots, self.slots[1:])]
        intervals.append(1440+self.slots[0]-self.slots[-1])
        if min(intervals) < 15:
            raise Invalid('CRON_MINIMUM_15_MINUTES')

    def _day_matches(self, date):
        dom, dow = date.day in self.day, (date.weekday()+1) % 7 in self.weekday
        if self.raw[2] == '*':
            return dow
        if self.raw[4] == '*':
            return dom
        return dom or dow

    def upcoming(self, after, count=5):
        if not isinstance(after, datetime) or after.tzinfo is None or type(count) is not int or not 1 <= count <= 16:
            raise Invalid('CRON_REFERENCE_INVALID')
        after = after.astimezone(timezone.utc)
        first = after.astimezone(self.zone).date()
        result = []
        for offset in range(366*8*count):
            date = first+timedelta(days=offset)
            if date.month not in self.month or not self._day_matches(date):
                continue
            candidates = set()
            for slot in self.slots:
                naive = datetime(date.year,date.month,date.day,slot//60,slot % 60)
                for fold in (0,1):
                    value = naive.replace(tzinfo=self.zone,fold=fold).astimezone(timezone.utc)
                    if value.astimezone(self.zone).replace(tzinfo=None) == naive and value > after:
                        candidates.add(value)
            for value in sorted(candidates):
                if result and value-result[-1] < timedelta(minutes=15):
                    # DST folds with non-hour offsets cannot violate admission.
                    continue
                result.append(value)
                if len(result) == count:
                    return result
        raise Invalid('CRON_NO_OCCURRENCE')

    def next(self, after):
        return self.upcoming(after, 1)[0]
