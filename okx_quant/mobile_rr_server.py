"""Authenticated LAN API for the RR companion: Demo orders and isolated live read-only access."""
from __future__ import annotations
import argparse, hashlib, hmac, json, os, re, socket, ssl, sqlite3, time
import base64
from contextlib import closing
from decimal import Decimal, ROUND_DOWN
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit
from okx_quant.models import OrderPlan, StrategyConfig
from okx_quant.okx_client import OkxRestClient
from roll_terminal_qt.runtime import load_runtime

TOKEN_RE = re.compile(r"^[A-Za-z0-9_-]{32,128}$")
DB = Path(os.environ.get("QQOKX_MOBILE_DB", "mobile_rr_orders.sqlite3"))
PROFILE = os.environ.get("QQOKX_MOBILE_DEMO_PROFILE", "").strip()
TOKEN = os.environ.get("QQOKX_MOBILE_TOKEN", "")
LIVE_READONLY_PROFILE = os.environ.get("QQOKX_MOBILE_LIVE_READONLY_PROFILE", "").strip()
LIVE_READONLY_TOKEN = os.environ.get("QQOKX_MOBILE_LIVE_READONLY_TOKEN", "")
CLIENT = OkxRestClient()

def runtime():
    if not PROFILE:
        raise RuntimeError("Set QQOKX_MOBILE_DEMO_PROFILE to an explicit Demo profile")
    rt = load_runtime(PROFILE)
    if not rt or rt.environment != "demo":
        raise RuntimeError("The selected profile must exist and be configured for Demo trading")
    return rt

def live_readonly_runtime():
    if not LIVE_READONLY_PROFILE:
        raise RuntimeError("Set QQOKX_MOBILE_LIVE_READONLY_PROFILE to an explicit live profile")
    rt = load_runtime(LIVE_READONLY_PROFILE)
    if not rt or rt.environment != "live":
        raise RuntimeError("The selected read-only profile must exist and be configured for live")
    return rt

def config(inst_id):
    rt = runtime()
    return StrategyConfig(inst_id=inst_id, bar="1H", ema_period=21, atr_period=14,
        atr_stop_multiplier=Decimal("1"), atr_take_multiplier=Decimal("2"),
        order_size=Decimal("1"), trade_mode=rt.trade_mode, signal_mode="both",
        position_mode=rt.position_mode, environment="demo", tp_sl_trigger_type="last")

def js(obj):
    from dataclasses import asdict, is_dataclass
    if is_dataclass(obj): obj = asdict(obj)
    return json.loads(json.dumps(obj, default=lambda x: str(x)))

def calculate_preview(body):
    inst=str(body.get("instId","")).upper(); side=body.get("side")
    if not re.fullmatch(r"[A-Z0-9-]{5,40}",inst) or side not in ("long","short"):
        raise ValueError("invalid instrument or side")
    entry,stop,tp,risk=map(Decimal,(str(body["entry"]),str(body["stop"]),str(body["target"]),str(body["risk"])))
    if not all(x.is_finite() and x>0 for x in (entry,stop,tp,risk)): raise ValueError("prices and risk must be positive")
    if (side=="long" and not stop<entry<tp) or (side=="short" and not tp<entry<stop): raise ValueError("invalid RR price order")
    instrument=CLIENT.get_instrument(inst)
    if instrument.inst_type!="SWAP" or instrument.ct_val is None or instrument.ct_val<=0 or instrument.ct_mult is None or instrument.ct_mult<=0 or instrument.settle_ccy!="USDT" or instrument.ct_val_ccy!=inst.split("-")[0]: raise ValueError("only linear USDT swaps are supported")
    if any(x is None or x<=0 for x in (instrument.tick_size,instrument.lot_size,instrument.min_size)): raise ValueError("invalid contract tick/lot/min size")
    if any(x%instrument.tick_size!=0 for x in (entry,stop,tp)): raise ValueError("prices must follow instrument tick size")
    ticker=CLIENT.get_ticker(inst); current=ticker.last
    if current is None or current<=0 or abs(current-entry)/current>Decimal("0.05"): raise ValueError("limit price is stale or more than 5% from current last price")
    loss_per_contract=abs(entry-stop)*instrument.ct_val*instrument.ct_mult
    size=(risk/loss_per_contract/instrument.lot_size).to_integral_value(rounding=ROUND_DOWN)*instrument.lot_size
    if size<instrument.min_size: raise ValueError("risk budget is below minimum contract size")
    effective_risk=size*loss_per_contract
    contract_value=instrument.ct_val*instrument.ct_mult
    gross_notional=size*contract_value*entry
    quote_ts=str(ticker.raw.get("ts") or int(time.time()*1000))
    return {"instId":inst,"side":side,"entry":decimal_text(entry),"stop":decimal_text(stop),"target":decimal_text(tp),"risk":decimal_text(risk),"size":decimal_text(size),"effectiveRisk":decimal_text(effective_risk),"grossNotional1x":decimal_text(gross_notional),"tickSize":decimal_text(instrument.tick_size),"lotSize":decimal_text(instrument.lot_size),"quote":decimal_text(current),"quoteTimestamp":quote_ts}, instrument, ticker

def sign_preview(payload):
    raw=json.dumps(payload,sort_keys=True,separators=(",",":")).encode(); sig=hmac.new(TOKEN.encode(),raw,hashlib.sha256).digest()
    return base64.urlsafe_b64encode(raw+sig).decode().rstrip("=")

def order_fingerprint(body):
    return json.dumps({k:v for k,v in body.items() if k!="previewToken"},sort_keys=True,separators=(",",":"))

def decimal_text(value):
    text=format(Decimal(value),"f")
    return text.rstrip("0").rstrip(".") if "." in text else text

def verify_preview(token, body):
    try:
        packed=base64.urlsafe_b64decode(token+"="*((4-len(token)%4)%4)); raw,sig=packed[:-32],packed[-32:]
        if not hmac.compare_digest(sig,hmac.new(TOKEN.encode(),raw,hashlib.sha256).digest()): return False
        previous=json.loads(raw); current,_,ticker=calculate_preview(body)
        if previous["input"]!={k:str(body[k]) for k in ("instId","side","entry","stop","target","risk")}: return False
        if time.time()*1000-float(previous["issuedAt"])>30000: return False
        for key in ("size","effectiveRisk","grossNotional1x","tickSize","lotSize"):
            if previous["preview"][key]!=current[key]: return False
        if abs(Decimal(current["quote"])-Decimal(previous["preview"]["quote"]))>max(Decimal(current["tickSize"])*2,Decimal(current["quote"])*Decimal("0.001")): return False
        return True
    except Exception: return False

class Handler(BaseHTTPRequestHandler):
    server_version = "QQOKXMobileDemo/1"
    def log_message(self, *args): pass
    def reply(self, code, data):
        body=json.dumps(data,ensure_ascii=False,separators=(",",":")).encode()
        self.send_response(code); self.send_header("Content-Type","application/json; charset=utf-8")
        self.send_header("Cache-Control","no-store"); self.send_header("Access-Control-Allow-Origin","*")
        self.send_header("Access-Control-Allow-Headers","Content-Type, X-QQOKX-Token")
        self.send_header("Access-Control-Allow-Methods","GET, POST, OPTIONS")
        self.send_header("Content-Length",str(len(body)))
        self.end_headers(); self.wfile.write(body)
    def handle_req(self):
        if self.command=="OPTIONS": return self.reply(200,{})
        parsed=urlsplit(self.path); bits=parsed.path.strip("/").split("/")
        if len(self.path)>2000: return self.reply(400,{"error":"invalid request"})
        is_live_readonly = bits[:2] == ["v1", "live"]
        expected_token = LIVE_READONLY_TOKEN if is_live_readonly else TOKEN
        if not TOKEN_RE.fullmatch(expected_token): return self.reply(503,{"error":"service is not configured"})
        if not hmac.compare_digest(self.headers.get("X-QQOKX-Token",""), expected_token): return self.reply(401,{"error":"unauthorized"})
        try:
            if self.command=="GET" and bits==["v1","market"]:
                from urllib.parse import parse_qs
                inst=parse_qs(parsed.query).get("instId",["BTC-USDT-SWAP"])[0].upper()
                rt=runtime(); ticker=CLIENT.get_ticker(inst); candles=CLIENT.get_candles(inst,"1H",100); instrument=CLIENT.get_instrument(inst)
                if instrument.inst_type!="SWAP" or instrument.settle_ccy!="USDT": return self.reply(400,{"error":"only USDT swaps are supported"})
                return self.reply(200,{"environment":"DEMO","profile":PROFILE,"ticker":{"instId":ticker.inst_id,"last":str(ticker.last),"mark":str(ticker.mark),"bid":str(ticker.bid),"ask":str(ticker.ask)},"candles":[{"ts":x.ts,"open":str(x.open),"high":str(x.high),"low":str(x.low),"close":str(x.close),"volume":str(x.volume)} for x in candles if x.confirmed],"instrument":{"instId":instrument.inst_id,"tickSize":str(instrument.tick_size),"lotSize":str(instrument.lot_size),"minSize":str(instrument.min_size)}})
            if self.command=="GET" and bits==["v1","positions"]:
                rt=runtime(); return self.reply(200,{"positions":[{"instId":x.inst_id,"posSide":x.pos_side,"position":str(x.position),"avgPrice":str(x.avg_price),"markPrice":str(x.mark_price),"unrealizedPnl":str(x.unrealized_pnl),"leverage":str(x.leverage)} for x in CLIENT.get_positions(rt.credentials,environment="demo",inst_type="SWAP",prefer_cache=False)]})
            if self.command=="GET" and bits==["v1","live","positions"]:
                rt=live_readonly_runtime()
                positions=CLIENT.get_positions(rt.credentials,environment="live",prefer_cache=False)
                return self.reply(200,{"environment":"LIVE","profile":LIVE_READONLY_PROFILE,"readOnly":True,"positions":[{"instId":x.inst_id,"instType":x.inst_type,"posSide":x.pos_side,"position":str(x.position),"avgPrice":str(x.avg_price),"markPrice":str(x.mark_price),"unrealizedPnl":str(x.unrealized_pnl),"leverage":str(x.leverage)} for x in positions]})
            if self.command=="POST" and bits==["v1","preview"]:
                if not self.headers.get("Content-Length","").isdigit() or int(self.headers["Content-Length"])>8192: return self.reply(400,{"error":"invalid body"})
                body=json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                try: preview,_,_=calculate_preview(body)
                except Exception as exc: return self.reply(400,{"error":str(exc)[:200]})
                inputs={k:str(body[k]) for k in ("instId","side","entry","stop","target","risk")}
                issued=int(time.time()*1000); token=sign_preview({"input":inputs,"preview":preview,"issuedAt":issued})
                return self.reply(200,{"environment":"DEMO","preview":preview,"previewToken":token,"issuedAt":issued,"expiresInMs":30000,"riskNote":"不含手续费、资金费、滑点及跳空风险；保证金显示为 1x 名义金额估算"})
            if self.command=="POST" and bits==["v1","orders"]:
                if self.headers.get("Content-Length","").isdigit() is False or int(self.headers["Content-Length"])>8192: return self.reply(400,{"error":"invalid body"})
                body=json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                req=str(body.get("requestId","")); fingerprint=order_fingerprint(body)
                DB.parent.mkdir(parents=True,exist_ok=True)
                with closing(sqlite3.connect(DB)) as db: db.execute("CREATE TABLE IF NOT EXISTS orders(request_id TEXT PRIMARY KEY, cl_ord_id TEXT NOT NULL, inst_id TEXT NOT NULL, payload TEXT NOT NULL, state TEXT NOT NULL, result TEXT)")
                if req:
                    with closing(sqlite3.connect(DB)) as db: prior=db.execute("SELECT payload,result,cl_ord_id FROM orders WHERE request_id=?",(req,)).fetchone()
                    if prior:
                        if prior[0]!=fingerprint: return self.reply(409,{"error":"requestId reused with different payload"})
                        if prior[1]: return self.reply(200,json.loads(prior[1]))
                        return self.reply(202,{"requestId":req,"clOrdId":prior[2],"state":"pending_check_status_before_retry"})
                if not verify_preview(str(body.get("previewToken","")),body): return self.reply(409,{"error":"preview expired or market/spec changed; refresh preview before submitting"})
                req=str(body.get("requestId","")); inst=str(body.get("instId","" )).upper(); side=body.get("side")
                if not re.fullmatch(r"[a-f0-9-]{32,36}",req) or not re.fullmatch(r"[A-Z0-9-]{5,40}",inst) or side not in ("long","short"): return self.reply(400,{"error":"invalid order"})
                entry,stop,tp,risk=map(Decimal,(str(body["entry"]),str(body["stop"]),str(body["target"]),str(body["risk"])))
                if not all(x.is_finite() and x>0 for x in (entry,stop,tp,risk)): return self.reply(400,{"error":"prices and risk must be positive"})
                if (side=="long" and not stop<entry<tp) or (side=="short" and not tp<entry<stop): return self.reply(400,{"error":"invalid RR price order"})
                rt=runtime(); cfg=config(inst); instrument=CLIENT.get_instrument(inst)
                if instrument.inst_type!="SWAP" or instrument.ct_val is None or instrument.ct_val<=0 or instrument.ct_mult is None or instrument.ct_mult<=0 or instrument.settle_ccy!="USDT" or instrument.ct_val_ccy!=inst.split("-")[0]: return self.reply(400,{"error":"only linear USDT swaps are supported"})
                ticker=CLIENT.get_ticker(inst)
                current=ticker.last
                if current is None or current<=0 or abs(current-entry)/current>Decimal("0.05"): return self.reply(400,{"error":"limit price is stale or more than 5% from current last price"})
                if any(x<=0 for x in (instrument.tick_size,instrument.lot_size,instrument.min_size)) or entry%instrument.tick_size!=0 or stop%instrument.tick_size!=0 or tp%instrument.tick_size!=0: return self.reply(400,{"error":"prices must follow instrument tick size"})
                loss_per_contract=abs(entry-stop)*instrument.ct_val*(instrument.ct_mult or Decimal(1))
                raw_size=risk/loss_per_contract
                size=(raw_size/instrument.lot_size).to_integral_value(rounding=ROUND_DOWN)*instrument.lot_size
                if size<instrument.min_size: return self.reply(400,{"error":"risk budget is below minimum contract size"})
                digest=hashlib.sha256(req.encode()).hexdigest()[:24]; clid="rr"+digest
                DB.parent.mkdir(parents=True,exist_ok=True)
                claimed=False
                with closing(sqlite3.connect(DB,timeout=10)) as db:
                    db.execute("BEGIN IMMEDIATE")
                    db.execute("CREATE TABLE IF NOT EXISTS orders(request_id TEXT PRIMARY KEY, cl_ord_id TEXT NOT NULL, inst_id TEXT NOT NULL, payload TEXT NOT NULL, state TEXT NOT NULL, result TEXT)")
                    row=db.execute("SELECT payload,state,result,inst_id FROM orders WHERE request_id=?",(req,)).fetchone()
                    fingerprint=order_fingerprint(body)
                    if row and row[0]!=fingerprint: return self.reply(409,{"error":"requestId reused with different payload"})
                    if row and row[2]: return self.reply(200,json.loads(row[2]))
                    if row:
                        return self.reply(202,{"requestId":req,"clOrdId":clid,"state":"pending_check_status_before_retry"})
                    db.execute("INSERT INTO orders(request_id,cl_ord_id,inst_id,payload,state,result) VALUES(?,?,?,?,?,NULL)",(req,clid,inst,fingerprint,"submitting")); db.commit(); claimed=True
                plan=OrderPlan(inst_id=inst,side="buy" if side=="long" else "sell",pos_side=side,size=size,take_profit=tp,stop_loss=stop,entry_reference=entry,atr_value=Decimal(0),signal="long" if side=="long" else "short",candle_ts=int(time.time()*1000))
                try:
                    placed=CLIENT.place_limit_order(rt.credentials,cfg,plan,cl_ord_id=clid,include_take_profit=True,include_attached_protection=True)
                except Exception:
                    # Resolve uncertain response by the persistent client order id before retrying.
                    try: status=CLIENT.get_order(rt.credentials,cfg,inst_id=inst,cl_ord_id=clid)
                    except Exception: return self.reply(202,{"requestId":req,"clOrdId":clid,"state":"unknown_check_status_before_retry"})
                    result={"requestId":req,"clOrdId":clid,"order":js(status),"state":status.state}
                else: result={"requestId":req,"clOrdId":clid,"order":js(placed),"state":"submitted_unverified"}
                with closing(sqlite3.connect(DB)) as db: db.execute("UPDATE orders SET state=?,result=? WHERE request_id=?",(result["state"],json.dumps(result,ensure_ascii=False),req)); db.commit()
                return self.reply(200,result)
            if self.command=="GET" and len(bits)==3 and bits[:2]==["v1","orders"]:
                with closing(sqlite3.connect(DB)) as db: row=db.execute("SELECT inst_id FROM orders WHERE cl_ord_id=?",(bits[2],)).fetchone()
                if not row: return self.reply(404,{"error":"order not found"})
                inst=row[0]; rt=runtime(); status=CLIENT.get_order(rt.credentials,config(inst),inst_id=inst,cl_ord_id=bits[2])
                return self.reply(200,{"order":js(status)})
            self.reply(404,{"error":"not found"})
        except Exception as exc: self.reply(502,{"error":str(exc)[:300]})
    do_OPTIONS=handle_req; do_GET=handle_req; do_POST=handle_req

def main():
    p=argparse.ArgumentParser(); p.add_argument("--host",default="127.0.0.1"); p.add_argument("--port",type=int,default=8787); p.add_argument("--cert"); p.add_argument("--key"); a=p.parse_args()
    if not PROFILE and not LIVE_READONLY_PROFILE: p.error("Configure an explicit Demo or live read-only profile")
    if PROFILE:
        if not TOKEN_RE.fullmatch(TOKEN): p.error("Set QQOKX_MOBILE_TOKEN to a random 32–128 character token")
        try: runtime()
        except Exception as e: p.error(str(e))
    if LIVE_READONLY_PROFILE:
        if not TOKEN_RE.fullmatch(LIVE_READONLY_TOKEN): p.error("Set QQOKX_MOBILE_LIVE_READONLY_TOKEN to a separate random 32–128 character token")
        if hmac.compare_digest(LIVE_READONLY_TOKEN, TOKEN): p.error("LIVE read-only token must be different from the Demo API token")
        try: live_readonly_runtime()
        except Exception as e: p.error(str(e))
    if bool(a.cert)!=bool(a.key): p.error("Provide both --cert and --key")
    if a.host not in ("127.0.0.1","::1","localhost") and not a.cert: p.error("LAN binding requires TLS")
    server=ThreadingHTTPServer((a.host,a.port),Handler)
    if a.cert:
        ctx=ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER); ctx.minimum_version=ssl.TLSVersion.TLSv1_2; ctx.load_cert_chain(a.cert,a.key); server.socket=ctx.wrap_socket(server.socket,server_side=True)
    print(f"Mobile companion API listening on {a.host}:{a.port} demo_profile={PROFILE} live_readonly_profile={LIVE_READONLY_PROFILE or 'disabled'}"); server.serve_forever()
if __name__=="__main__": main()


