"""Validate export hashes, keys, relationships and expected KPI with stdlib."""
import argparse,csv,json,hashlib,math
from pathlib import Path
from decimal import Decimal
KEYS={'dim_client':['client_id'],'dim_carrier':['carrier_id'],'dim_product':['product_code'],'dim_date':['date_key'],'fact_order_line':['order_id','line_number'],'fact_shipment':['shipment_id'],'fact_incident':['incident_id'],'fact_risk_current':['shipment_id'],'audit_attempts':['event_id'],'control_latest':['layer','entity'],'data_health':['layer','entity']}
def read(path):
 with path.open(encoding='utf-8-sig',newline='') as h:r=csv.DictReader(h);return r.fieldnames,list(r)
def require(ok,message):
 if not ok:raise ValueError(message)
def validate(data,relationships,expected=None):
 manifest=json.loads((data/'manifest.json').read_text());tables={}
 for m in manifest['tables']:
  name=m['table'];file=data/(name+'.csv');require(hashlib.sha256(file.read_bytes()).hexdigest()==m['sha256'],'Hash '+name);cols,rows=read(file);require(cols==m['columns'] and len(rows)==m['rows'],'Schema/count '+name);keys=[tuple(r[c] for c in KEYS[name]) for r in rows];require(all(all(k) for k in keys) and len(keys)==len(set(keys)),'Key '+name);tables[name]=rows
 _,rels=read(relationships)
 for r in rels:
  values={x[r['from_column']] for x in tables[r['from_table']]};require(all(x[r['to_column']] in values for x in tables[r['to_table']]),'Foreign key '+str(r))
 dates={r['date_key'] for r in tables['dim_date']}
 for name in ['fact_order_line','fact_shipment','fact_incident']:
  for r in tables[name]:
   for c,v in r.items():
    if c.endswith('_date_key') and v:require(v in dates,'Date outside calendar')
 shipments=tables['fact_shipment'];lines=tables['fact_order_line'];risk=tables['fact_risk_current'];delivered=[r for r in shipments if r['actual_delivery_at']];on=sum(r['is_late']=='0' for r in delivered)
 for r in shipments:require((bool(r['actual_delivery_at']) and r['is_late'] in ['0','1']) or (not r['actual_delivery_at'] and not r['is_late']),'Unknown delivery incorrectly labelled')
 idx={r['shipment_id']:r for r in shipments}
 for r in risk:
  s=idx[r['shipment_id']];require(s['dispatch_at'] and not s['actual_delivery_at'],'Ineligible shipment');require(r['model_version']==manifest['model'],'Model');require(0<=float(r['late_probability'])<=1,'Probability');require(int(r['is_high_risk'])==int(float(r['late_probability'])>=float(r['decision_threshold'])),'Risk decision')
 computed={'clients':len(tables['dim_client']),'orders':len({r['order_id'] for r in lines}),'order_lines':len(lines),'shipments':len(shipments),'delivered':len(delivered),'on_time':on,'late':len(delivered)-on,'pending':len(shipments)-len(delivered),'incidents':len(tables['fact_incident']),'order_amount_eur':str(sum((Decimal(r['line_amount']) for r in lines),Decimal(0)).quantize(Decimal('.01'))),'risk_rows':len(risk),'risk_alerts':sum(int(r['is_high_risk']) for r in risk),'on_time_pct':on/len(delivered)*100 if delivered else None}
 for k,v in computed.items():
  target=manifest['kpi'][k];require(math.isclose(v,target,abs_tol=1e-10) if isinstance(v,float) else v==target,'KPI '+k)
 if expected:
  target=json.loads(expected.read_text())
  for k,v in computed.items():require(str(v)==str(target[k]),'Reference KPI '+k)
 print(json.dumps({'status':'PASS','tables':len(tables),'relationships':len(rels),'computed':computed,'scope':'CSV and arithmetic; M/DAX require Power BI engine'},ensure_ascii=False,indent=2))
if __name__=='__main__':
 kit=Path(__file__).resolve().parents[1];p=argparse.ArgumentParser(description=__doc__);p.add_argument('--data',type=Path,default=kit/'data');p.add_argument('--relationships',type=Path,default=kit/'relationships.csv');p.add_argument('--expected',type=Path);a=p.parse_args();validate(a.data,a.relationships,a.expected)
