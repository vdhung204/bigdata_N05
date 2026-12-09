#!/usr/bin/env python3
"""TV2: manifest-driven download and HDFS ingestion. No data cleaning."""
import argparse, csv, hashlib, json, os, shutil, subprocess, sys, uuid, zipfile
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

REPO = Path(__file__).resolve().parents[2]
ROOT = Path(os.environ.get('AQ_DATA_ROOT', str(Path.home()/'air_quality_data'))).expanduser()
SPOOL = Path(os.environ.get('AQ_LOG_SPOOL', str(ROOT/'logs/spool')))
CODES = {'42101','42401','42602','44201','81102','88101'}
YEARS = {str(y) for y in range(2020,2026)}
CHUNK = 8*1024**2
LOCAL_RUN = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')+'_'+uuid.uuid4().hex[:8]
RUN = os.environ.get('AQ_RUN_ID') or LOCAL_RUN

def hdfs(*args, capture=False):
    r = subprocess.run(['hdfs','dfs',*args], check=True, stdout=subprocess.PIPE if capture else None, text=True)
    return r.stdout.strip() if capture else None

def exists(path):
    r=subprocess.run(['hdfs','dfs','-test','-e',path])
    if r.returncode not in (0,1): raise RuntimeError('HDFS test failed: '+path)
    return r.returncode==0

def digest(path):
    h=hashlib.sha256()
    with path.open('rb') as f:
        for block in iter(lambda:f.read(CHUNK), b''): h.update(block)
    return h.hexdigest()

def manifest(name):
    with (REPO/'01_Dataset/manifest'/name).open(encoding='utf-8-sig',newline='') as f: return list(csv.DictReader(f))

def select(scope, year, code):
    hourly=manifest('manifest_hourly.csv'); supp=manifest('manifest_supplementary.csv')
    assert len(hourly)==36 and {(r['year'],r['parameter_code']) for r in hourly}=={(y,c) for y in YEARS for c in CODES}, 'Hourly scope mismatch'
    expected={'aqs_sites.zip','aqs_monitors.zip'}|{f'daily_aqi_by_county_{y}.zip' for y in YEARS}
    assert len(supp)==8 and {r['file_name'] for r in supp}==expected, 'Supplementary scope mismatch'
    for r in hourly:
        if r['file_name']!=f"hourly_{r['parameter_code']}_{r['year']}.zip": raise ValueError('Hourly filename mismatch')
    return (hourly if scope=='full' else [r for r in hourly if r['year']==year and r['parameter_code']==code])+supp

def log(file, status, message):
    SPOOL.mkdir(parents=True,exist_ok=True)
    job=LOCAL_RUN+'_'+uuid.uuid4().hex[:8]
    item={'timestamp':datetime.now(timezone.utc).isoformat(),'run_id':RUN,'job_id':job,'file_name':file,'component':'hdfs','status':status,'input_rows':None,'output_rows':None,'reject_rows':None,'message':message}
    # publish closed files only; same filesystem rename, hidden temp not in spool
    pending=SPOOL.parent/'pending'; pending.mkdir(exist_ok=True)
    tmp=pending/(job+'.json'); tmp.write_text(json.dumps(item,ensure_ascii=False)+'\n',encoding='utf-8'); tmp.replace(SPOOL/tmp.name)
    print(status,file,message,flush=True)

def remote_digest(path):
    p=subprocess.Popen(['hdfs','dfs','-cat',path],stdout=subprocess.PIPE)
    h=hashlib.sha256()
    try:
        for b in iter(lambda:p.stdout.read(CHUNK),b''): h.update(b)
        if p.wait()!=0: raise RuntimeError('HDFS read failed')
        return h.hexdigest()
    finally:
        p.stdout.close()
        if p.poll() is None: p.kill(); p.wait()

def ingest(r, verify_only=False):
    name=r['file_name']; hourly=name.startswith('hourly_'); stem=Path(name).stem+'.csv'
    url=urlparse(r['source_url'])
    if url.scheme!='https' or url.netloc!='aqs.epa.gov' or url.path!='/aqsweb/airdata/'+name: raise ValueError('Unexpected URL: '+name)
    if hourly: target=f"/air_quality/raw/hourly/year={r['year']}/parameter_code={r['parameter_code']}/{stem}"
    elif name.startswith('daily_aqi'): target=f'/air_quality/raw/daily_aqi/year={name[-8:-4]}/{stem}'
    else: target='/air_quality/metadata/'+stem
    local=(ROOT/'downloads' if hourly else ROOT/'supplementary/downloads')/name
    # Support previous TV2 directory layout without copying originals.
    if not local.exists() and not hourly:
        for old in [Path.home()/'air_quality_data/supplementary/downloads'/name, ROOT/'daily_aqi/downloads'/name]:
            if old.is_file(): local=old; break
    local.parent.mkdir(parents=True,exist_ok=True)
    def valid(): return local.is_file() and local.stat().st_size==int(r['size_bytes']) and digest(local)==r['sha256'].lower()
    if not valid():
        if verify_only: raise RuntimeError('ZIP missing or hash mismatch: '+str(local))
        if local.exists(): raise RuntimeError('Existing ZIP mismatch; preserve and investigate: '+str(local))
        part=local.with_suffix('.zip.part')
        subprocess.run(['wget','-c','-O',str(part),r['source_url']],check=True)
        if part.stat().st_size!=int(r['size_bytes']) or digest(part)!=r['sha256'].lower(): raise RuntimeError('Download hash mismatch: '+name)
        part.replace(local)
    with zipfile.ZipFile(local) as z:
        members=[m for m in z.infolist() if not m.is_dir()]
        if len(members)!=1 or members[0].filename!=stem: raise RuntimeError('Unexpected ZIP members: '+name)
        member=members[0]
        if verify_only:
            if int(hdfs('-stat','%b',target,capture=True))!=member.file_size: raise RuntimeError('HDFS size mismatch')
            log(name,'SUCCESS','Verified ZIP SHA256 and HDFS size; not content hash'); return
        if hourly:
            # Stream directly from ZIP to HDFS: avoid a second full local CSV.
            if exists(target):
                if int(hdfs('-stat','%b',target,capture=True))!=member.file_size: raise RuntimeError('Existing HDFS size mismatch')
                log(name,'SUCCESS','Existing HDFS size matches; not rehashed'); return
            if shutil.disk_usage(ROOT).free < member.file_size+2*1024**3: raise RuntimeError('Insufficient physical disk space')
            hdfs('-mkdir','-p',target.rsplit('/',1)[0]); tmp=target+'.'+LOCAL_RUN+'.tmp'
            proc=subprocess.Popen(['hdfs','dfs','-put','-',tmp],stdin=subprocess.PIPE)
            h=hashlib.sha256(); count=0
            try:
                with z.open(member) as f:
                    for b in iter(lambda:f.read(CHUNK),b''):
                        proc.stdin.write(b); h.update(b); count+=len(b)
                proc.stdin.close()
                if proc.wait()!=0 or count!=member.file_size or int(hdfs('-stat','%b',tmp,capture=True))!=count: raise RuntimeError('Upload size/read failure')
                if remote_digest(tmp)!=h.hexdigest(): raise RuntimeError('HDFS SHA256 mismatch')
                if exists(target): raise RuntimeError('Target appeared concurrently')
                hdfs('-mv',tmp,target)
            finally:
                if proc.poll() is None: proc.kill(); proc.wait()
                if exists(tmp): hdfs('-rm','-f',tmp)
        else:
            out=ROOT/'supplementary/extracted'/stem; out.parent.mkdir(parents=True,exist_ok=True)
            part=out.with_suffix('.csv.'+LOCAL_RUN+'.tmp')
            try:
                with z.open(member) as f, part.open('wb') as w: shutil.copyfileobj(f,w,CHUNK)
                if part.stat().st_size!=member.file_size: raise RuntimeError('Extracted size mismatch')
                if out.exists() and digest(out)!=digest(part): raise RuntimeError('Existing local CSV mismatch')
                if not out.exists(): part.replace(out)
            finally: part.unlink(missing_ok=True)
            if exists(target):
                if remote_digest(target)!=digest(out): raise RuntimeError('Existing HDFS hash mismatch')
            else:
                hdfs('-mkdir','-p',target.rsplit('/',1)[0]); tmp=target+'.'+LOCAL_RUN+'.tmp'
                try:
                    hdfs('-put',str(out),tmp)
                    if remote_digest(tmp)!=digest(out): raise RuntimeError('HDFS hash mismatch')
                    if exists(target): raise RuntimeError('Target appeared concurrently')
                    hdfs('-mv',tmp,target)
                finally:
                    if exists(tmp): hdfs('-rm','-f',tmp)
        log(name,'SUCCESS','ZIP SHA256 and CSV content verified')

def main():
    ap=argparse.ArgumentParser(); ap.add_argument('--scope',choices=['sample','full'],default='sample'); ap.add_argument('--year',choices=sorted(YEARS),default='2020'); ap.add_argument('--code',choices=sorted(CODES),default='88101'); ap.add_argument('--verify-only',action='store_true'); args=ap.parse_args()
    hdfs('-ls','/'); ROOT.mkdir(parents=True,exist_ok=True)
    for r in select(args.scope,args.year,args.code):
        try: ingest(r,args.verify_only)
        except Exception as e:
            log(r['file_name'],'FAILED',type(e).__name__+': '+str(e)); raise
    print('TV2_BOOTSTRAP_OK',args.scope,flush=True)
if __name__=='__main__': main()
