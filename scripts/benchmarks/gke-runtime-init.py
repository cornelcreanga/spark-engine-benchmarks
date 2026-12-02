#!/usr/bin/env python3
"""Initialize a pinned Spark runtime inside GKE without publishing the Spark base image."""
import concurrent.futures
import hashlib
import json
from pathlib import Path
import shutil
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT=Path('/runtime')
CONFIG=Path('/runtime-config/runtime.json')


def download(url, target, headers=None):
    for attempt in range(8):
        try:
            request=urllib.request.Request(url,headers=headers or {})
            target.parent.mkdir(parents=True,exist_ok=True)
            with urllib.request.urlopen(request,timeout=120) as response,target.open('wb') as stream:
                shutil.copyfileobj(response,stream,1024*1024)
            return
        except (urllib.error.URLError,TimeoutError):
            if attempt==7:raise
            time.sleep(min(2**attempt,10))


def main():
    config=json.loads(CONFIG.read_text())
    for name,text in config['files'].items():
        path=ROOT/name
        if not path.resolve().is_relative_to(ROOT.resolve()):raise ValueError('Unsafe asset path')
        path.parent.mkdir(parents=True,exist_ok=True);path.write_text(text)
    # Token stays in process memory and is never written to disk or printed.
    token=None
    for attempt in range(8):
        try:
            request=urllib.request.Request('http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token',
                                          headers={'Metadata-Flavor':'Google'})
            with urllib.request.urlopen(request,timeout=15) as response:token=json.load(response)['access_token']
            break
        except (urllib.error.URLError,TimeoutError):
            if attempt==7:raise
            time.sleep(min(2**attempt,10))
    app=config['application']
    path=urllib.parse.urlparse(app['uri']);bucket=path.netloc;key=path.path.lstrip('/')
    url='https://storage.googleapis.com/storage/v1/b/'+bucket+'/o/'+urllib.parse.quote(key,safe='')+'?alt=media'
    target=ROOT/'spark-bench-jobs.jar'
    download(url,target,{'Authorization':'Bearer '+token})
    with target.open('rb') as stream:observed=hashlib.file_digest(stream,'sha256').hexdigest()
    if observed!=app['sha256']:raise RuntimeError('Application JAR checksum mismatch')
    def fetch(artifact):
        target=ROOT/'jars'/artifact['filename']
        download(artifact['uri'],target)
        with target.open('rb') as stream:observed=hashlib.file_digest(stream,'sha256').hexdigest()
        if observed!=artifact['sha256']:raise RuntimeError('Runtime JAR checksum mismatch: '+target.name)
        print('Verified',target.name,flush=True)
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:list(pool.map(fetch,config['artifacts']))
    print('Runtime initialized; no credential files created',flush=True)


if __name__=='__main__':main()
