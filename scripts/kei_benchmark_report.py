"""Summarize measured local Kei test results, never connect to a database."""
import argparse
import json
from pathlib import Path
import statistics
import xml.etree.ElementTree as ET


def summarize(paths):
    initial,inputs,plans=[],[],[]
    for path in paths:
        path=Path(path)
        if path.stat().st_size>10*1024*1024:
            raise ValueError('Benchmark report exceeds the local evidence size limit')
        root=ET.parse(path).getroot()
        for case in root.iter('testcase'):
            properties=case.find('properties')
            if properties is None:continue
            selected=[item for item in properties if item.get('name') in {
                'kei_benchmark','input_batch_comparison','input_batch_plan'}]
            if not selected:continue
            if case.find('failure') is not None or case.find('error') is not None or case.find('skipped') is not None:
                raise ValueError('Benchmark evidence contains an unsuccessful measurement')
            for item in selected:
                destination={'kei_benchmark':initial,'input_batch_comparison':inputs,'input_batch_plan':plans}[item.get('name')]
                destination.append(json.loads(item.get('value')))
    if not initial or not inputs or not plans:
        raise ValueError('Initial-publication, captured-input and query-plan evidence are all required')
    reference=initial[0]
    if any(row.get('protocol')!=1 or row['semantic']!=reference['semantic']
            or row['code_sha256']!=reference['code_sha256'] for row in initial):
        raise ValueError('Cannot compare mixed code or different executive results')
    summaries=[]
    for backend in sorted({row['backend'] for row in initial}):
        group=[row for row in initial if row['backend']==backend]
        if {(row['position'],row['variant']) for row in group}!={
                ('AB1','combined'),('AB2','producer'),('BA1','producer'),('BA2','combined')} or len(group)!=4:
            raise ValueError('Each backend requires exactly one complete AB/BA comparison')
        variants={}
        for variant in ('combined','producer'):
            measurements=[row['metrics'] for row in group if row['variant']==variant]
            variants[variant]={field:round(statistics.median(row[field] for row in measurements),6)
                for field in ('wall_seconds','actual_poll_wait_seconds','objects_per_wall_second','sql_statements')}
        summaries.append(dict(backend=backend,median=variants,
            measured_wall_speedup=round(variants['combined']['wall_seconds']/variants['producer']['wall_seconds'],3)))
    if {row['mode'] for row in plans}!={'literal','generic'}:
        raise ValueError('Both literal and generic PostgreSQL plans are required')
    return dict(protocol=1,scope='LOCAL_SYNTHETIC_CANDIDATE_NOT_PRODUCTION_ACCEPTANCE',
        code_sha256=reference['code_sha256'],initial_publication=dict(summary=summaries,measurements=initial),
        captured_inputs=dict(measurements=inputs,postgres_plans=plans),
        limitations=['The baseline is the retained combined scheduler, not an old release binary.',
            'Same current Root and captured-input optimization in both scheduling variants.',
            'Two measurements per variant/backend; not a statistical production guarantee.',
            'Fixed resource admission sample; no cloud consumers, transfer load or enforced container CPU quota.',
            'RSS includes setup and other cases in the same process; not per-worker peak memory.',
            'Input timing compares one per-key pass followed by one batch pass; query counts are the stable invariant.'])


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('reports',nargs='+',type=Path)
    options=parser.parse_args()
    try:result=summarize(options.reports)
    except (ValueError,OSError,KeyError,TypeError,ET.ParseError) as error:
        parser.exit(2,'Invalid or incomplete local benchmark evidence ('+type(error).__name__+').\n')
    print(json.dumps(result,sort_keys=True,indent=2))


if __name__=='__main__':main()
