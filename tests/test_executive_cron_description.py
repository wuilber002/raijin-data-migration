"""Human schedule labels use the canonical parser, without changing execution."""
from datetime import datetime,timezone

import pytest
from app.executive_cron import Schedule


@pytest.mark.parametrize('expression,label',[
    ('0 * * * *','Executar a cada 1 hora'),
    ('0 1 * * *','Executar todos os dias à 01:00'),
    ('15 * * * *','Executar a cada 1 hora, no minuto 15'),
    ('*/15 * * * *','Executar a cada 15 minutos'),
    ('*/20 * * * *','Executar a cada 20 minutos'),
    ('*/30 * * * *','Executar a cada 30 minutos'),
    ('*/45 * * * *','Executar nos minutos 00 e 45 de todas as horas'),
    ('0 */2 * * *','Executar a cada 2 horas'),
    ('0 */5 * * *','Executar às 00:00, 05:00, 10:00, 15:00 e 20:00'),
    ('0 1,13 * * *','Executar a cada 12 horas, começando à 01:00'),
    ('0 1 * * 1-5','Executar à 01:00; de segunda a sexta-feira'),
    ('0 1 * * 0,6','Executar à 01:00; aos sábados e domingos'),
    ('0 1 * * 7','Executar à 01:00; dias da semana: domingo'),
    ('0 1 * * 0,7','Executar à 01:00; dias da semana: domingo'),
    ('0 1 1,15 * *','Executar à 01:00; dias 1 e 15 do mês'),
    ('0 1 1 * 1','Executar à 01:00; (dia 1 do mês OU dias da semana: segunda-feira)'),
    ('0 1 */1 * 1','Executar todos os dias à 01:00'),
    ('0 1 * 1,7 *','Executar todos os dias à 01:00; meses: janeiro e julho'),
    ('0 1 31 2 *','Executar à 01:00; dia 31 do mês; meses: fevereiro'),
    ('0,30 9-11 * * 1-5','Executar nos minutos 00 e 30, nas horas 9 a 11; de segunda a sexta-feira'),
])
def test_label_exactly_describes_parsed_fields(expression,label):
    schedule=Schedule(expression)
    before=(schedule.expression,schedule.slots[:],schedule.minute.copy(),schedule.hour.copy(),
        schedule.day.copy(),schedule.month.copy(),schedule.weekday.copy())
    assert schedule.description()==label
    assert before==(schedule.expression,schedule.slots,schedule.minute,schedule.hour,
        schedule.day,schedule.month,schedule.weekday)


@pytest.mark.parametrize('expression,days,weekdays,months,interval',[
    ('0 1 1 * 1',[1],[1],[],1440),
    ('0 1 */1 * 1',[],[],[],1440),
    ('*/45 * * 1,12 0,7',[],[0],[1,12],None),
    ('0 1,13 1,15 * *',[1,15],[],[],720),
])
def test_schedule_display_uses_canonical_day_and_interval_rules(expression,days,weekdays,months,interval):
    schedule=Schedule(expression)
    assert schedule.display_fields()==dict(hours=sorted(schedule.hour),minutes=sorted(schedule.minute),
        interval=interval,days=days,weekdays=weekdays,months=months)


def test_daily_and_hourly_labels_do_not_change_occurrences():
    at=datetime(2026,12,9,3,tzinfo=timezone.utc)
    daily=Schedule('0 1 * * *');hourly=Schedule('0 * * * *')
    assert daily.description()!=hourly.description()
    assert daily.upcoming(at,2)==[datetime(2026,12,9,4,tzinfo=timezone.utc),datetime(2026,12,10,4,tzinfo=timezone.utc)]
    assert hourly.upcoming(at,2)==[datetime(2026,12,9,4,tzinfo=timezone.utc),datetime(2026,12,9,5,tzinfo=timezone.utc)]
