#!/usr/bin/env python3
"""Load validated source CSV into three MySQL tables; do not change raw files."""
import os
import csv
import re
import subprocess
import tempfile
import uuid
from pathlib import Path

DB = 'air_quality'
ROOT = Path(os.environ.get('AQ_DATA_ROOT', str(Path.home() / 'air_quality_data'))).expanduser()
META = Path(os.environ.get('AQ_META_DIR', str(ROOT / 'supplementary/extracted')))
AQI = Path(os.environ.get('AQ_AQI_DIR', str(ROOT / 'supplementary/extracted')))
SPECS = [
    ('aqs_sites', [META/'aqs_sites.csv'], 20994, 28,
     ('state_code','county_code','site_number')),
    ('aqs_monitors', [META/'aqs_monitors.csv'], 370090, 32,
     ('state_code','county_code','site_number','parameter_code','poc')),
    ('daily_aqi_by_county', [AQI/f'daily_aqi_by_county_{y}.csv' for y in range(2020,2026)],
     1955380, 10, ('state_code','county_code','aqi_date')),
]
AQI_HEADER = ['State Name','county Name','State Code','County Code','Date','AQI',
              'Category','Defining Parameter','Defining Site','Number of Sites Reporting']


def mysql(sql):
    return subprocess.check_output(['sudo','mysql','--batch','--skip-column-names',
        '--default-character-set=utf8mb4',DB], input=sql, text=True).strip()


def ident(s):
    if not re.fullmatch(r'[a-z][a-z0-9_]*', s):
        raise ValueError(f'Unsafe SQL identifier: {s}')
    return '`'+s+'`'


def name(s):
    out = re.sub(r'[^a-z0-9]+','_',s.lower()).strip('_')
    return 'aqi_date' if out == 'date' else out


def tsv(s):
    if not s.strip():
        return r'\N'
    return (s.replace('\\',r'\\').replace('\x00',r'\0')
            .replace('\t',r'\t').replace('\n',r'\n')
            .replace('\r',r'\r').replace('\x1a',r'\Z'))


def load(spec, secure):
    table, paths, expected, ncols, keys = spec
    print(f'\n===== {table} =====', flush=True)
    with paths[0].open(encoding='utf-8-sig',newline='') as f:
        header = next(csv.reader(f,strict=True))
    cols = [name(s) for s in header]
    if len(cols)!=ncols or len(set(cols))!=ncols or not set(keys)<=set(cols):
        raise RuntimeError(f'Unexpected header: {header}')
    if table == 'daily_aqi_by_county' and header != AQI_HEADER:
        raise RuntimeError(f'Unexpected Daily AQI header: {header}')
    exists = mysql(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='{DB}' AND table_name='{table}';")
    if exists == '1':
        actual = int(mysql(f'SELECT COUNT(*) FROM {ident(table)};'))
        if actual != expected:
            raise RuntimeError(f'Existing table {table} has {actual} rows, expected {expected}; no overwrite performed')
        print(f'EXISTING: {actual:,} rows; skipped (count only, no overwrite)',flush=True)
        return
    tag = uuid.uuid4().hex[:12]
    stage = 'tv2_stage_'+tag
    dest = secure / ('tv2_'+tag+'.tsv')
    if not re.fullmatch(r'/[a-zA-Z0-9_./-]+',str(dest)):
        raise RuntimeError(f'Unsupported secure_file_priv path: {dest}')
    created = False
    installed = False
    with tempfile.TemporaryDirectory(prefix='tv2_mysql_') as temp:
        t = Path(temp)/'source.tsv'
        total = 0
        with t.open('w',encoding='utf-8',newline='') as out:
            for p in paths:
                count = 0
                with p.open(encoding='utf-8-sig',newline='') as f:
                    reader = csv.reader(f,strict=True)
                    if next(reader) != header:
                        raise RuntimeError(f'Header mismatch: {p}')
                    for row in reader:
                        if len(row) != ncols:
                            raise RuntimeError(f'{p}: wrong column count at CSV line {reader.line_num}')
                        if any(not row[cols.index(k)].strip() for k in keys):
                            raise RuntimeError(f'{p}: empty primary key at CSV line {reader.line_num}')
                        out.write('\t'.join(map(tsv,row))+'\n')
                        count += 1
                total += count
                print(f'{p.name}: {count:,} rows',flush=True)
        if total != expected:
            raise RuntimeError(f'CSV rows {total} != expected {expected}; stopped before import')
        defs = []
        for col in cols:
            if col == 'aqi_date' and table == 'daily_aqi_by_county':
                typ = 'DATE NOT NULL'
            elif col in keys:
                typ = 'VARCHAR(16) NOT NULL'
            elif table == 'daily_aqi_by_county' and col in ('aqi','number_of_sites_reporting'):
                typ = 'INT UNSIGNED NULL'
            else:
                typ = 'TEXT NULL'
            defs.append(f'{ident(col)} {typ}')
        defs.append('PRIMARY KEY ('+','.join(map(ident,keys))+')')
        try:
            mysql(f'CREATE TABLE {ident(stage)} ('+','.join(defs)+') ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;')
            created = True
            subprocess.run(['sudo','install','-m','0640','-o','mysql','-g','mysql',str(t),str(dest)],check=True)
            installed = True
            sql = ("SET SESSION sql_mode='STRICT_ALL_TABLES,NO_ENGINE_SUBSTITUTION';\n"
                   f"LOAD DATA INFILE '{dest}' INTO TABLE {ident(stage)} CHARACTER SET utf8mb4 "
                   +r"FIELDS TERMINATED BY '\t' ESCAPED BY '\\' LINES TERMINATED BY '\n' "
                   +'('+','.join(map(ident,cols))+');\nSHOW COUNT(*) WARNINGS;')
            warnings = int(mysql(sql))
            if warnings:
                raise RuntimeError(f'LOAD DATA returned {warnings} warnings; not publishing table')
            actual = int(mysql(f'SELECT COUNT(*) FROM {ident(stage)};'))
            if actual != total:
                raise RuntimeError(f'MySQL rows {actual} != source rows {total}')
            mysql(f'RENAME TABLE {ident(stage)} TO {ident(table)};')
            created = False
            print(f'MYSQL IMPORT OK: {actual:,} rows',flush=True)
        finally:
            if installed:
                subprocess.run(['sudo','rm','-f',str(dest)],check=True)
            if created:
                mysql(f'DROP TABLE IF EXISTS {ident(stage)};')


def main():
    subprocess.run(['sudo','-v'],check=True)
    raw = mysql('SELECT @@secure_file_priv;')
    if raw == 'NULL' or not raw:
        raise RuntimeError('Expected a configured MySQL secure_file_priv directory; no global settings changed. Run sudo mysql -e "SELECT @@secure_file_priv;"')
    secure = Path(raw)
    print(f'MySQL secure_file_priv: {secure}',flush=True)
    for spec in SPECS:
        load(spec,secure)
    print('\nMYSQL IMPORT COMPLETED',flush=True)

if __name__ == '__main__':
    main()
