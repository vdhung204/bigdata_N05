import csv,io,subprocess
specs={'aqs_sites':(20994,28,{'state_code','county_code','site_number'}),'aqs_monitors':(370090,32,{'state_code','county_code','site_number','parameter_code','poc'}),'daily_aqi_by_county':(1955380,10,{'state_code','county_code','aqi_date'})}
for table,(expected,width,keys) in specs.items():
    p=subprocess.Popen(['hdfs','dfs','-cat',f'/air_quality/jdbc/{table}.csv'],stdout=subprocess.PIPE)
    try:
        with io.TextIOWrapper(p.stdout,encoding='utf-8',newline='') as f:
            reader=csv.reader(f,strict=True); header=next(reader)
            if len(header)!=width or len(set(header))!=width or not keys.issubset(header): raise ValueError('Header mismatch '+table)
            n=0
            for row in reader:
                if len(row)!=width: raise ValueError('CSV width mismatch '+table)
                n+=1
        if p.wait()!=0 or n!=expected: raise RuntimeError(f'{table}: rows {n} != {expected} or read failed')
        print(f'{table}: CSV rows {n} OK')
    finally:
        if p.poll() is None: p.kill(); p.wait()
