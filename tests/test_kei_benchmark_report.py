import json
import xml.etree.ElementTree as ET

import pytest

from scripts.kei_benchmark_report import summarize


def evidence(tmp_path,change=None):
    root=ET.Element('testsuite')
    records=[]
    for position,variant,seconds in [('AB1','combined',5),('AB2','producer',3),('BA1','producer',3),('BA2','combined',5)]:
        records.append(('kei_benchmark',dict(protocol=1,backend='postgresql',position=position,variant=variant,
            semantic={'files':1002},code_sha256={'worker':'a'},metrics=dict(wall_seconds=seconds,
                actual_poll_wait_seconds=1,objects_per_wall_second=1002/seconds,sql_statements=100))))
    records.extend([('input_batch_comparison',dict(backend='postgresql',results={})),
        ('input_batch_plan',dict(mode='literal')),('input_batch_plan',dict(mode='generic'))])
    if change:change(records)
    for key,value in records:
        case=ET.SubElement(root,'testcase')
        props=ET.SubElement(case,'properties')
        ET.SubElement(props,'property',name=key,value=json.dumps(value))
    path=tmp_path/'results.xml'
    ET.ElementTree(root).write(path)
    return path


def test_summary_uses_successful_same_code_ab_ba_only(tmp_path):
    result=summarize([evidence(tmp_path)])
    assert result['initial_publication']['summary'][0]['measured_wall_speedup']==1.667
    assert result['scope']=='LOCAL_SYNTHETIC_CANDIDATE_NOT_PRODUCTION_ACCEPTANCE'


@pytest.mark.parametrize('change',[
    lambda rows:rows.pop(0),lambda rows:rows[1][1]['semantic'].update(files=0),
    lambda rows:rows[1][1]['code_sha256'].update(worker='different'),lambda rows:rows.pop(),
])
def test_partial_or_noncomparable_measurements_are_rejected(tmp_path,change):
    with pytest.raises(ValueError):summarize([evidence(tmp_path,change)])


def test_failed_measurement_is_not_reported_as_a_gain(tmp_path):
    path=evidence(tmp_path)
    root=ET.parse(path)
    ET.SubElement(root.getroot().find('testcase'),'failure')
    root.write(path)
    with pytest.raises(ValueError):summarize([path])
