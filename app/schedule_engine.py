"""Strict five-field numeric cron, IANA zones and UTC durable due times.

No ticking minute scan. At most eight years per requested occurrence are considered;
nonexistent local times are skipped and repeated local times stay distinct.
"""
from datetime import datetime, timedelta, timezone
import re
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError


class Invalid(ValueError):
    pass


def _listed(values):
    values=list(values)
    return values[0] if len(values)==1 else ', '.join(values[:-1])+' e '+values[-1]


def _numbers(values):
    """Compact consecutive runs without changing the expanded cron values."""
    groups=[]
    for value in sorted(values):
        if groups and value==groups[-1][-1]+1:groups[-1].append(value)
        else:groups.append([value])
    labels=[]
    for group in groups:
        if len(group)>2:labels.append(str(group[0])+' a '+str(group[-1]))
        else:labels.extend(map(str,group))
    return _listed(labels)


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
    minimum_minutes = 15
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
        if min(intervals) < self.minimum_minutes:
            raise Invalid(f'CRON_MINIMUM_{self.minimum_minutes}_MINUTES')

    def _day_matches(self, date):
        dom, dow = date.day in self.day, (date.weekday()+1) % 7 in self.weekday
        if self.raw[2] == '*':
            return dow
        if self.raw[4] == '*':
            return dom
        return dom or dow

    def _interval(self):
        gaps=[b-a for a,b in zip(self.slots,self.slots[1:])]
        gaps.append(1440+self.slots[0]-self.slots[-1])
        return gaps[0] if len(set(gaps))==1 else None

    def display_fields(self):
        """Bounded presentation data for live locale changes, not a second cron parser."""
        days = [] if self.raw[2]=='*' else sorted(self.day)
        weekdays = [] if self.raw[4]=='*' else sorted(self.weekday)
        # An unrestricted side of an explicit OR matches every day.
        if len(days)==31 or len(weekdays)==7:
            days,weekdays=[],[]
        return dict(minutes=sorted(self.minute), hours=sorted(self.hour),
                    interval=self._interval(), days=days, weekdays=weekdays,
                    months=[] if len(self.month)==12 else sorted(self.month))

    def description(self):
        """Describe the parsed schedule, including cron's day-of-month OR rule.

        Only presentation: no occurrence search, network/DB I/O or mutation.
        Irregular steps (e.g. minutes 00/45) must not claim a fixed interval.
        """
        minutes=sorted(self.minute);hours=sorted(self.hour)
        if len(self.slots)==1:
            clock='à '+f'{hours[0]:02d}:{minutes[0]:02d}'
        else:
            interval=self._interval()
            if interval and interval>=60 and interval%60==0:
                count=interval//60
                clock=f'a cada {count} '+('hora' if count==1 else 'horas')
                if count==1 and minutes[0]:clock+=f', no minuto {minutes[0]:02d}'
                elif self.slots[0]:clock+=f', começando à {hours[0]:02d}:{minutes[0]:02d}'
            elif interval and self.slots[0]==0:
                clock=f'a cada {interval} minutos'
            elif len(minutes)==1:
                clock='às '+_listed(f'{hour:02d}:{minutes[0]:02d}' for hour in hours)
            else:
                clock='nos minutos '+_listed(f'{minute:02d}' for minute in minutes)
                clock+=(' de todas as horas' if len(hours)==24 else ', nas horas '+_numbers(hours))
        weekdays=('domingo','segunda-feira','terça-feira','quarta-feira','quinta-feira','sexta-feira','sábado')
        dom='todos os dias' if len(self.day)==31 else ('dia ' if len(self.day)==1 else 'dias ')+_numbers(self.day)+' do mês'
        dow=('todos os dias' if len(self.weekday)==7 else 'de segunda a sexta-feira' if self.weekday=={1,2,3,4,5}
            else 'aos sábados e domingos' if self.weekday=={0,6} else
            'dias da semana: '+_listed(weekdays[value] for value in sorted(self.weekday)))
        if self.raw[2]=='*':days=dow
        elif self.raw[4]=='*':days=dom
        elif dom=='todos os dias' or dow=='todos os dias':days='todos os dias'
        else:days='('+dom+' OU '+dow+')'
        result='Executar '+(('todos os dias '+clock) if len(self.slots)==1 and days=='todos os dias' else clock)
        if days!='todos os dias':result+='; '+days
        if len(self.month)!=12:
            months=('janeiro','fevereiro','março','abril','maio','junho','julho','agosto','setembro','outubro','novembro','dezembro')
            result+='; meses: '+_listed(months[value-1] for value in sorted(self.month))
        return result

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
                if result and value-result[-1] < timedelta(minutes=self.minimum_minutes):
                    # DST folds with non-hour offsets cannot violate admission.
                    continue
                result.append(value)
                if len(result) == count:
                    return result
        raise Invalid('CRON_NO_OCCURRENCE')

    def next(self, after):
        return self.upcoming(after, 1)[0]


class DiscoverySchedule(Schedule):
    """P0 policy is stricter than report/backup cadence."""
    minimum_minutes = 360

    def __init__(self, expression, zone='America/Sao_Paulo'):
        if zone not in ('America/Sao_Paulo', 'UTC'):
            raise Invalid('TIMEZONE_INVALID')
        super().__init__(expression, zone)
