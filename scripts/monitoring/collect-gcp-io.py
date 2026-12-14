#!/usr/bin/env python3
"""Read GCS server counters for an isolated benchmark window; no monitoring changes."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import subprocess
import urllib.error
import urllib.parse
import urllib.request


def instant(value):
    return datetime.fromisoformat(value.replace('Z','+00:00'))


def stamp(value):
    return datetime.fromtimestamp(value,timezone.utc).isoformat().replace('+00:00','Z')


def aggregate(series, start, end):
    methods={}
    for item in series:
        labels=item['metric'].get('labels',{})
        method=labels.get('method','unknown');code=labels.get('response_code','unknown')
        group=methods.setdefault(method,dict(total=0,fullyContained=0,byResponseCode={},points=0))
        for point in item.get('points',[]):
            value=point['value']
            if 'int64Value' not in value:continue
            left=instant(point['interval']['startTime']);right=instant(point['interval']['endTime'])
            if right<=start or left>=end:continue
            amount=int(value['int64Value']);group['total']+=amount;group['points']+=1
            group['byResponseCode'][code]=group['byResponseCode'].get(code,0)+amount
            if left>=start and right<=end:group['fullyContained']+=amount
    return methods


class Monitoring:
    def __init__(self, project):
        self.base='https://monitoring.googleapis.com/v3/projects/'+project
        self.token=subprocess.check_output(['gcloud','auth','print-access-token'],text=True).strip()

    def get(self, suffix, params=None):
        url=self.base+suffix+('?' + urllib.parse.urlencode(params) if params else '')
        request=urllib.request.Request(url,headers={'Authorization':'Bearer '+self.token})
        with urllib.request.urlopen(request,timeout=60) as response:return json.load(response)

    def series(self, metric, filters, start, end):
        params={'filter':'metric.type="'+metric+'" AND '+filters,'interval.startTime':start,
                'interval.endTime':end,'view':'FULL','pageSize':'1000'}
        result=[]
        while True:
            page=self.get('/timeSeries',params);result+=page.get('timeSeries',[])
            if not page.get('nextPageToken'):return result
            params['pageToken']=page['nextPageToken']


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--project',required=True);p.add_argument('--bucket',required=True)
    p.add_argument('--start',required=True);p.add_argument('--end',required=True)
    p.add_argument('--output',type=Path,required=True);args=p.parse_args()
    start,end=instant(args.start),instant(args.end)
    if end<=start:raise ValueError('End must be after start')
    left=int(start.timestamp()//60)*60;right=int((end.timestamp()+59)//60)*60
    api=Monitoring(args.project);raw={};errors={}
    filters='resource.type="gcs_bucket" AND resource.labels.bucket_name="'+args.bucket+'"'
    for key,metric in [('servedBytes','storage.googleapis.com/network/sent_bytes_count'),
                       ('requests','storage.googleapis.com/api/request_count')]:
        try:raw[key]=api.series(metric,filters,stamp(left),stamp(right))
        except urllib.error.HTTPError as error:errors[key]=dict(status=error.code,reason=error.reason)
    try:
        raw['consumerLatencyDescriptor']=api.get('/metricDescriptors/serviceruntime.googleapis.com/api/request_latencies')
        raw['consumerLatency']=api.series('serviceruntime.googleapis.com/api/request_latencies',
            'resource.type="consumed_api" AND resource.labels.service="storage.googleapis.com"',stamp(left),stamp(right))
    except urllib.error.HTTPError as error:errors['consumerLatency']=dict(status=error.code,reason=error.reason)
    counts={key:aggregate(raw.get(key,[]),start,end) for key in ['servedBytes','requests']}
    reads=counts['servedBytes'].get('ReadObject')
    result=dict(status='ok' if reads else 'partial',exactWindow=dict(start=args.start,end=args.end),
        metricWindow=dict(start=stamp(left),end=stamp(right)),counters=counts,
        objectReadBytesInOverlappingPeriods=reads['total'] if reads else None,
        objectReadBytesInFullyContainedPeriods=reads['fullyContained'] if reads else None,
        consumerLatencyAvailable=bool(raw.get('consumerLatency')),errors=errors,
        notes=['GCS DELTA metrics use 60-second periods and can arrive 210 seconds late. Boundary periods may include activity outside exact application bounds.',
               'ReadObject includes Parquet ranges, footers, table metadata, runtime JAR downloads and report reads; this is bucket/server traffic, not a pure projected-Parquet-column byte count.',
               'Include bytes for CANCELLED reads: a client can close a range read after receiving needed bytes; this status alone is not evidence of failed data reads.',
               'Keep engine windows disjoint. Spark/Comet task input counters are retained per query but use different reader accounting.',
               'Consumer API latency is project-wide/server-observed when available; it does not measure executor socket or connection-pool wait. Missing metrics are unavailable, never zero.'],raw=raw)
    args.output.parent.mkdir(parents=True,exist_ok=True)
    args.output.write_text(json.dumps(result,indent=2)+'\n')
    print(json.dumps({key:result[key] for key in ['status','objectReadBytesInOverlappingPeriods','consumerLatencyAvailable']}))


if __name__=='__main__':main()
