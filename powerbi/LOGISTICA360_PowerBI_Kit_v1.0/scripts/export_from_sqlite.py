"""Read-only export of a selected local Gold snapshot; no model approval or ETL."""
import argparse,csv,json,sqlite3,hashlib
from pathlib import Path
from decimal import Decimal
from datetime import datetime,timezone

def export(database,output,version,cut):
 database=database.resolve()
 if not database.is_file():raise FileNotFoundError(database)
 queries=json.loads(Path(__file__).with_name('export_queries.json').read_text());output.mkdir(parents=True,exist_ok=True);data={};metadata=[]
 with sqlite3.connect(database.as_uri()+'?mode=ro',uri=True) as db:
  db.row_factory=sqlite3.Row;db.execute('BEGIN')
  if not db.execute('SELECT 1 FROM gold_shipment_predictions WHERE model_version=? LIMIT 1',(version,)).fetchone():raise ValueError('Selected model has no predictions; no other model is chosen implicitly')
  for name,sql in queries.items():
   cursor=db.execute(sql,(version,) if name=='fact_risk_current' else ());columns=[c[0] for c in cursor.description if not c[0].startswith('_')];records=[{c:r[c] for c in columns} for r in cursor];data[name]=records;file=output/(name+'.csv')
   with file.open('w',encoding='utf-8-sig',newline='') as h:w=csv.DictWriter(h,fieldnames=columns);w.writeheader();w.writerows(records)
   metadata.append({'table':name,'rows':len(records),'columns':columns,'sha256':hashlib.sha256(file.read_bytes()).hexdigest()})
  s=data['fact_shipment'];l=data['fact_order_line'];risk=data['fact_risk_current'];delivered=[r for r in s if r['actual_delivery_at']];on=sum(r['is_late']==0 for r in delivered);thresholds={r['decision_threshold'] for r in risk}
  kpi={'clients':len(data['dim_client']),'orders':len({r['order_id'] for r in l}),'orders_silver':db.execute('SELECT COUNT(*) FROM silver_orders').fetchone()[0],'order_lines':len(l),'shipments':len(s),'delivered':len(delivered),'on_time':on,'late':len(delivered)-on,'pending':len(s)-len(delivered),'on_time_pct':on/len(delivered)*100 if delivered else None,'order_amount_eur':str(sum((Decimal(str(r['line_amount'])) for r in l),Decimal(0)).quantize(Decimal('.01'))),'incidents':len(data['fact_incident']),'risk_rows':len(risk),'risk_alerts':sum(r['is_high_risk'] for r in risk),'risk_threshold':next(iter(thresholds)) if len(thresholds)==1 else None,'model_version':version,'source_cut_madrid':cut}
  manifest={'project_version':'2.1.0','model':version,'cut_madrid':cut,'exported_at_utc':datetime.now(timezone.utc).isoformat(),'data_kind':'local reference snapshot; provenance supplied by operator','tables':metadata,'kpi':kpi};(output/'manifest.json').write_text(json.dumps(manifest,ensure_ascii=False,indent=2));return kpi
if __name__=='__main__':
 p=argparse.ArgumentParser(description=__doc__);p.add_argument('--database',type=Path,required=True);p.add_argument('--output',type=Path,required=True);p.add_argument('--model-version',required=True);p.add_argument('--source-cut-madrid',required=True);a=p.parse_args();print(json.dumps(export(a.database,a.output,a.model_version,a.source_cut_madrid),indent=2))
