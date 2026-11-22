#!/usr/bin/env python3
"""Read existing CloudWatch EBS/EC2 counters for a benchmark window using AWS CLI."""
import argparse
from datetime import datetime, timedelta
import json
from pathlib import Path
import subprocess


def main():
    p=argparse.ArgumentParser(description=__doc__)
    for name in ['context','region','start','end','output']: p.add_argument('--'+name,required=True)
    p.add_argument('--profile',default='benchmark')
    p.add_argument('--s3-bucket', help='Bucket with request metrics already enabled')
    p.add_argument('--s3-filter-id', default='benchmark-warehouse')
    a=p.parse_args();out=Path(a.output);out.mkdir(parents=True,exist_ok=True)
    def run(command):
        return json.loads(subprocess.check_output(command,text=True,timeout=120))
    aws=['aws','--profile',a.profile,'--region',a.region]
    nodes=run(['kubectl','--context',a.context,'get','nodes','-o','json'])['items']
    ids=[n['spec']['providerID'].split('/')[-1] for n in nodes]
    instances=run(aws+['ec2','describe-instances','--instance-ids',*ids])
    (out/'instances.json').write_text(json.dumps(instances,indent=2)+'\n')
    volumes=[v['Ebs']['VolumeId'] for r in instances['Reservations'] for i in r['Instances'] for v in i['BlockDeviceMappings'] if 'Ebs' in v]
    queries=[]
    def query(namespace,dimension,resource,metric,stat):
        queries.append(dict(Id='m'+str(len(queries)),Label=resource+'/'+metric,MetricStat=dict(Metric=dict(Namespace=namespace,MetricName=metric,Dimensions=[dict(Name=dimension,Value=resource)]),Period=60,Stat=stat),ReturnData=True))
    for iid in ids:
        for metric in ['InstanceEBSIOPSExceededCheck','InstanceEBSThroughputExceededCheck']:query('AWS/EC2','InstanceId',iid,metric,'Maximum')
        for metric in ['NetworkIn','NetworkOut']:query('AWS/EC2','InstanceId',iid,metric,'Sum')
    for vid in volumes:
        for metric in ['VolumeIOPSExceededCheck','VolumeThroughputExceededCheck','VolumeStalledIOCheck']:query('AWS/EBS','VolumeId',vid,metric,'Maximum')
        query('AWS/EBS','VolumeId',vid,'VolumeQueueLength','Average')
        for metric in ['VolumeReadBytes','VolumeWriteBytes','VolumeReadOps','VolumeWriteOps','VolumeTotalReadTime','VolumeTotalWriteTime']:query('AWS/EBS','VolumeId',vid,metric,'Sum')
    if a.s3_bucket:
        for metric, stat in [(m,'Sum') for m in ['AllRequests','GetRequests','PutRequests','HeadRequests','ListRequests','BytesDownloaded','BytesUploaded','4xxErrors','5xxErrors']] + [(m,s) for m in ['FirstByteLatency','TotalRequestLatency'] for s in ['Average','p95','p99','Sum','SampleCount']]:
            queries.append(dict(Id='m'+str(len(queries)), Label=a.s3_bucket+'/'+metric+'/'+stat,
                                MetricStat=dict(Metric=dict(Namespace='AWS/S3',MetricName=metric,
                                Dimensions=[dict(Name='BucketName',Value=a.s3_bucket),dict(Name='FilterId',Value=a.s3_filter_id)]),Period=60,Stat=stat),ReturnData=True))
    start=datetime.fromisoformat(a.start.replace('Z','+00:00')).replace(second=0,microsecond=0)
    end=datetime.fromisoformat(a.end.replace('Z','+00:00'))
    if end.second or end.microsecond: end=(end+timedelta(minutes=1)).replace(second=0,microsecond=0)
    request=dict(MetricDataQueries=queries,StartTime=start.isoformat(),EndTime=end.isoformat(),ScanBy='TimestampAscending')
    requestfile=out/'request.json';requestfile.write_text(json.dumps(request,indent=2)+'\n')
    result=run(aws+['cloudwatch','get-metric-data','--cli-input-json','file://'+str(requestfile)])
    (out/'metrics.json').write_text(json.dumps(result,indent=2)+'\n')
    summary=[]
    for series in result['MetricDataResults']:
        values=series.get('Values',[])
        summary.append(dict(metric=series['Label'],status=series['StatusCode'],samples=len(values),maximum=max(values) if values else None,total=sum(values) if values and any(q['Label']==series['Label'] and q['MetricStat']['Stat'] in ['Sum','SampleCount'] for q in queries) else None,minutesExceeded=sum(v>0 for v in values) if 'ExceededCheck' in series['Label'] else None))
    (out/'summary.json').write_text(json.dumps(dict(start=a.start,end=a.end,queryStart=start.isoformat(),queryEnd=end.isoformat(),series=summary,notes='EBS checks apply to attached EBS volumes, not local NVMe scratch. No datapoints means unavailable, not zero. EC2 basic network metrics may have five-minute resolution. Minute-aligned query includes boundary-period activity outside exact application bounds. Read-only metrics collection; does not enable monitoring. S3 request metrics require an existing bucket metrics configuration, are prospective/best effort, and 5xx does not isolate 503 SlowDown. Latency is S3 server-observed, not SDK connection-pool/DNS/TLS/retry wait.'),indent=2)+'\n')
    print('Saved',len(summary),'metric series to',out)

if __name__=='__main__':main()
