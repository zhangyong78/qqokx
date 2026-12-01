"""Modal settings and reason-library editors for the offline replay trainer."""
from __future__ import annotations

import copy
import math
import tkinter as tk
import uuid
from tkinter import messagebox, simpledialog, ttk


DEFAULT_SETTINGS = {
    **{f"ema{p}_visible": True for p in (21, 55, 114, 233)},
    **{f"ema{p}_period": p for p in (21, 55, 114, 233)},
    **{f"ema{p}_color": c for p, c in ((21, "#f0717d"), (55, "#36c49a"), (114, "#b08ae0"), (233, "#f08a55"))},
    "ema21_width": 1.5,
    "ema55_width": 1.0,
    "ema114_width": 2.0,
    "ema233_width": 3.0,
    "speed_ms": 250, "lookback": 3, "rr_stop_lookback": 3, "rr_atr_multiplier": .5,
    "offset_mode": "fixed", "offset": 0.0,
    "fee_offset_multiplier": 2.0,
    "rr": 2.0, "entry_mode": "close", "qty": 1.0, "risk_cash": 100.0,
    "fee_rate": .0005, "slippage": 0.0, "touch_tolerance_pct": 0.0,
    "dynamic_stop_enabled": True, "break_even_trigger_r": 2.0, "trailing_start_r": 3.0,
    "trailing_first_lock_r": 1.0, "trailing_step_r": 1.0, "dynamic_fee_offset_enabled": True,
    "wick_body": 2.0, "wick_range": .55, "retrace": .6,
    "enabled_patterns": ["长上影", "长下影", "双线向上反转", "双线向下反转", "三线向上反转", "三线向下反转"],
    "flat_pct": .01, "gentle_pct": .05, "steep_pct": .15, "slope_lookback": 5,
}

DEFAULT_REASONS = [
    {"id": f"builtin:{i}", "name": name, "category": category, "active": True, "source": source}
    for i, (name, category, source) in enumerate([
        ("EMA233线上多头", "EMA233框架", "研究候选"), ("EMA233线下空头", "EMA233框架", "研究候选"),
        ("233收盘突破确认", "EMA233框架", "研究候选"), ("233收盘跌破确认", "EMA233框架", "研究候选"),
        ("114上穿233（金叉）", "均线交叉", "研究候选"), ("114下穿233（死叉）", "均线交叉", "研究候选"),
        ("首次回踩EMA21", "均线回踩", "用户经验待验证"), ("首次回踩EMA55", "均线回踩", "用户经验待验证"),
        ("首次回踩EMA114", "均线回踩", "用户经验待验证"), ("首次回踩EMA233", "均线回踩", "用户经验待验证"),
        ("均线排列与斜率", "趋势结构", "研究候选"), ("关键支撑/阻力", "关键位置", "用户经验待验证"),
        ("长上影/长下影", "反转形态", "研究候选"), ("双线/三线反转", "反转形态", "研究候选"),
        ("风险过滤通过", "风险管理", "用户经验待验证"), ("风险过滤未通过", "风险管理", "用户经验待验证"),
        ("止盈退出管理", "退出管理", "用户经验待验证"), ("止损退出管理", "退出管理", "用户经验待验证"),
        ("移动止损/保本", "退出管理", "用户经验待验证"), ("季节性假设（仅标签）", "季节性", "候选标签"),
    ])
]


def _modal(parent, title, geometry):
    win = tk.Toplevel(parent)
    win.title(title)
    win.geometry(geometry)
    win.transient(parent)
    win.grab_set()
    return win


def edit_settings(parent, settings: dict) -> dict | None:
    values = {**DEFAULT_SETTINGS, **copy.deepcopy(settings)}
    result = {"value": None}
    win = _modal(parent, "复盘训练参数", "740x540")
    footer = ttk.Frame(win, padding=(14, 8, 14, 12))
    footer.pack(side="bottom", fill="x")
    ttk.Separator(win).pack(side="bottom", fill="x")
    tabs = ttk.Notebook(win)
    tabs.pack(fill="both", expand=True, padx=14, pady=(12, 8))
    trading, averages, replay = (ttk.Frame(tabs, padding=10) for _ in range(3))
    for page, title in ((trading, "交易与风控"), (averages, "均线显示"), (replay, "回放与扫描")):
        tabs.add(page, text=title, padding=(8, 4))
        for column in range(2):
            page.columnconfigure(column, weight=1, uniform="settings_column")
    tabs.enable_traversal()
    entries = {}
    choices = {
        "offset_mode": {"fixed": "固定价差", "percent": "价格百分比", "atr": "ATR 倍数", "fee2x": "手续费倍数"},
        "entry_mode": {"close": "当前收盘", "next_open": "下一根开盘"},
    }

    def section(page, title, row, column, span=1):
        box = ttk.LabelFrame(page, text=title, padding=(12, 8))
        box.grid(row=row, column=column, columnspan=span, sticky="nsew", padx=5, pady=(0, 10))
        box.columnconfigure(0, weight=1)
        return box

    def entry(box, key, row, column, width=12, state="normal"):
        widget = ttk.Entry(box, width=width)
        widget.insert(0, "" if values[key] is None else str(values[key]))
        widget.configure(state=state)
        widget.grid(row=row, column=column, sticky="ew", padx=(0, 4), pady=3)
        entries[key] = widget

    def fields(box, specs, start=0):
        for row, (key, label) in enumerate(specs, start):
            ttk.Label(box, text=label).grid(row=row, column=0, sticky="w", padx=(0, 10), pady=3)
            if key in choices:
                options = choices[key]
                widget = ttk.Combobox(box, values=list(options.values()), state="readonly", width=10)
                widget.set(options.get(values[key], values[key]))
                widget.grid(row=row, column=1, sticky="ew", padx=(0, 4), pady=3)
                entries[key] = widget
            else:
                state = "normal"
                if key == "risk_cash":
                    state = "readonly"
                elif key == "qty" and values.get("risk_cash") is not None:
                    state = "disabled"
                entry(box, key, row, 1, state=state)

    def checkbox(box, key, row, column, text="", span=1, sticky="w"):
        variable = tk.BooleanVar(win, value=bool(values[key]))
        entries[key] = variable
        ttk.Checkbutton(box, text=text, variable=variable).grid(
            row=row, column=column, columnspan=span, sticky=sticky, pady=3)

    quick = section(trading, "快捷开仓", 0, 0)
    fields(quick, (("entry_mode", "入场方式"), ("lookback", "止损参考 K 线数"),
                   ("offset_mode", "止损偏移方式"), ("offset", "偏移值（固定 / % / ATR）")))
    entries["offset"].bind(
        "<FocusIn>", lambda event: event.widget.after_idle(lambda: event.widget.selection_range(0, tk.END)))
    rr = section(trading, "RR 多 / 空", 0, 1)
    fields(rr, (("rr_stop_lookback", "止损参考 K 线数（含当前）"),
                ("rr_atr_multiplier", "止损 ATR 缓冲倍数")))
    dynamic = section(trading, "移动止损", 1, 0)
    checkbox(dynamic, "dynamic_stop_enabled", 0, 0, "启用移动止损（替代固定止盈）", span=2)
    checkbox(dynamic, "dynamic_fee_offset_enabled", 1, 0, "计入双边手续费偏移", span=2)
    fields(dynamic, (("break_even_trigger_r", "保本触发（R）"), ("trailing_start_r", "锁盈触发（R）"),
                     ("trailing_first_lock_r", "首档锁盈（R）"), ("trailing_step_r", "移动步长（R）")), start=2)
    costs = section(trading, "仓位、收益与成本", 1, 1)
    fields(costs, (("risk_cash", "每笔止损风险（U）"), ("qty", "固定数量（以损定量时停用）"),
                   ("rr", "默认净风险收益比"), ("fee_offset_multiplier", "手续费补偿倍数（2=双边）"),
                   ("fee_rate", "手续费率"), ("slippage", "滑点率")))

    ema_box = section(averages, "图表均线", 0, 0, span=2)
    for column, label in enumerate(("槽位", "显示", "周期", "颜色", "线宽", "线型")):
        ttk.Label(ema_box, text=label).grid(row=0, column=column, padx=(0, 8), pady=(0, 6))
        ema_box.columnconfigure(column, weight=1)
    for row, period in enumerate((21, 55, 114, 233), 1):
        ttk.Label(ema_box, text=f"EMA 槽位 {row}").grid(row=row, column=0, pady=3)
        checkbox(ema_box, f"ema{period}_visible", row, 1, sticky="")
        for column, suffix, width in ((2, "period", 7), (3, "color", 12), (4, "width", 7)):
            entry(ema_box, f"ema{period}_{suffix}", row, column, width=width)
        ttk.Label(ema_box, text="实线" if row <= 2 else "虚线").grid(row=row, column=5, pady=3)
    ttk.Label(ema_box, text="周期与样式应用到四张图表。", padding=(0, 8, 0, 0)).grid(
        row=5, column=0, columnspan=6, sticky="w")

    playback = section(replay, "播放与均线扫描", 0, 0)
    fields(playback, (("speed_ms", "播放间隔（毫秒）"), ("touch_tolerance_pct", "EMA 触碰容差（%）")))
    slope = section(replay, "均线斜率", 1, 0)
    fields(slope, (("flat_pct", "趋平阈值（% / 根）"), ("gentle_pct", "缓慢阈值（% / 根）"),
                   ("steep_pct", "大角度阈值（% / 根）"), ("slope_lookback", "回看 K 线数")))
    pattern_box = section(replay, "扫描暂停形态", 0, 1)
    enabled = {}
    for index, name in enumerate(DEFAULT_SETTINGS["enabled_patterns"]):
        variable = tk.BooleanVar(win, value=name in values["enabled_patterns"])
        enabled[name] = variable
        ttk.Checkbutton(pattern_box, text=name, variable=variable).grid(
            row=index // 2, column=index % 2, sticky="w", padx=(0, 8), pady=3)
    pattern_params = section(replay, "形态判定参数", 1, 1)
    fields(pattern_params, (("wick_body", "长影线 / 实体倍数"), ("wick_range", "长影线 / 振幅比例"),
                            ("retrace", "反转实体回撤比例")))
    def accept():
        try:
            out=copy.deepcopy(values)
            for key,widget in entries.items():
                if key.endswith("_visible") or key in ('dynamic_stop_enabled','dynamic_fee_offset_enabled'):out[key]=bool(widget.get())
                elif isinstance(widget,ttk.Combobox):
                    out[key]=next((code for code,label in choices[key].items() if label==widget.get()),widget.get())
                elif key=="risk_cash":out[key]=float(widget.get()) if widget.get().strip() else None
                elif key.endswith("_color"):out[key]=widget.get().strip()
                else:out[key]=float(widget.get())
            period_keys=tuple(f"ema{p}_period" for p in (21,55,114,233))
            for key in ("speed_ms","lookback","rr_stop_lookback","slope_lookback",*period_keys):
                if not math.isfinite(out[key]) or not float(out[key]).is_integer():
                    raise ValueError(f"{key}必须是整数")
                out[key]=int(out[key])
            for key in period_keys:
                if not 1<=out[key]<=5000:raise ValueError(f"{key}必须在1到5000之间")
            numeric=[v for k,v in out.items() if isinstance(v,(int,float)) and not isinstance(v,bool)]
            if any(not math.isfinite(float(v)) for v in numeric):raise ValueError("数值不能为NaN或无穷大")
            for p in (21,55,114,233):
                color=out[f"ema{p}_color"]
                try:win.winfo_rgb(color)
                except tk.TclError as exc:raise ValueError(f"EMA{p}颜色无效：{color}") from exc
                if not 0<float(out[f"ema{p}_width"])<=10:raise ValueError(f"EMA{p}线宽需大于0且不超过10")
            out["enabled_patterns"]=[n for n,v in enabled.items() if v.get()]
            if not 0<=out["fee_rate"]<1 or not 0<=out["slippage"]<1 or out["rr"]<=0 or out["qty"]<=0:raise ValueError("RR/数量需为正数，费率和滑点须在[0,1)")
            if out["offset"]<0 or out["touch_tolerance_pct"]<0 or out["wick_body"]<0:raise ValueError("偏移、触碰容差和影线实体倍数不能小于0")
            if out["fee_offset_multiplier"]<0:raise ValueError("手续费偏移倍数不能小于0")
            if any(out[key]<0 for key in ('break_even_trigger_r','trailing_start_r','trailing_first_lock_r')) or out['trailing_step_r']<=0:
                raise ValueError("移动止损R参数不能小于0，移动步长必须大于0")
            if not 0<out["wick_range"]<=1 or not 0<out["retrace"]<=1:raise ValueError("影线振幅比例和实体回撤比例须在(0,1]内")
            if out["risk_cash"]!=100:raise ValueError("当前训练规则固定每笔止损风险为100 U")
            if out["rr_atr_multiplier"]<0:raise ValueError("RR止损ATR倍数不能小于0")
            if not 0<=out["flat_pct"]<=out["gentle_pct"]<=out["steep_pct"]:raise ValueError("斜率阈值需满足 趋平≤缓慢≤大角度")
            if out["speed_ms"]<25 or out["lookback"]<1 or out["rr_stop_lookback"]<1 or out["slope_lookback"]<1:raise ValueError("速度和回看根数超出有效范围")
            result["value"]=out;win.destroy()
        except Exception as exc:messagebox.showwarning("参数无效",str(exc),parent=win)
    ttk.Button(footer, text="取消", command=win.destroy).pack(side="right")
    ttk.Button(footer, text="确定", command=accept).pack(side="right", padx=8)
    win.bind("<Escape>", lambda _event: win.destroy())
    win.update_idletasks()
    win.minsize(win.winfo_reqwidth(), win.winfo_reqheight())
    parent.wait_window(win)
    return result["value"]


def manage_reasons(parent, library: list[dict], selected: list[str]):
    result={"value":None}; items=copy.deepcopy(library or DEFAULT_REASONS); chosen=set(selected or [])
    win=_modal(parent,"理由标签管理","640x520")
    ttk.Label(win,text="勾选本次交易理由；新增、改名、分类和启停在确认时一起保存。季节性假设仅作标签。",wraplength=600).pack(anchor="w",padx=10,pady=6)
    body=ttk.Frame(win);body.pack(fill="both",expand=True,padx=8)
    cols=("selected","name","category","active","source")
    tree=ttk.Treeview(body,columns=cols,show="headings",selectmode="browse")
    for col,title,width in zip(cols,("选中","理由名称","父分类","启用","来源"),(55,220,130,65,90)):
        tree.heading(col,text=title);tree.column(col,width=width,stretch=col in ("name","category"))
    scroll=ttk.Scrollbar(body,orient="vertical",command=tree.yview);tree.configure(yscrollcommand=scroll.set)
    tree.pack(side="left",fill="both",expand=True);scroll.pack(side="right",fill="y")
    def refresh():
        tree.delete(*tree.get_children())
        for item in items:tree.insert("","end",iid=str(item["id"]),values=("✓" if item["id"] in chosen else "",item["name"],item.get("category",""),"是" if item.get("active",True) else "否",item.get("source","自定义")))
    refresh()
    def pick(_e=None):
        row=tree.focus()
        if row:
            if row in chosen:chosen.remove(row)
            else:chosen.add(row)
            refresh();tree.focus(row);tree.selection_set(row)
    tree.bind("<Double-1>",pick)
    def current():
        row=tree.focus();return next((x for x in items if str(x["id"])==row),None)
    buttons=ttk.Frame(win);buttons.pack(fill="x",padx=8,pady=6)
    def add():
        name=simpledialog.askstring("新增理由","理由名称",parent=win)
        if not name or not name.strip():return
        cat=simpledialog.askstring("父分类","父分类（可留空）",parent=win) or ""
        ident=f"custom:{uuid.uuid4()}";items.append({"id":ident,"name":name.strip(),"category":cat.strip(),"active":True,"source":"自定义"});refresh()
    def rename():
        item=current()
        if not item:return
        name=simpledialog.askstring("改名","新名称",initialvalue=item["name"],parent=win)
        if name and name.strip():item["name"]=name.strip()
        cat=simpledialog.askstring("父分类","父分类",initialvalue=item.get("category",""),parent=win)
        if cat is not None:item["category"]=cat.strip()
        refresh()
    def toggle():
        item=current()
        if item:item["active"]=not item.get("active",True);refresh()
    def delete():
        item=current()
        if item and messagebox.askyesno("删除理由",f"从标签库删除“{item['name']}”？历史交易快照不会变化。",parent=win):
            items.remove(item);chosen.discard(item["id"]);refresh()
    def choose(selected_state):
        item=current()
        if item:
            if selected_state and item.get("active",True):chosen.add(item["id"])
            else:chosen.discard(item["id"])
            refresh()
    ttk.Button(buttons,text="选中",command=lambda:choose(True)).pack(side="left")
    ttk.Button(buttons,text="取消选中",command=lambda:choose(False)).pack(side="left",padx=3)
    ttk.Button(buttons,text="新增",command=add).pack(side="left",padx=3);ttk.Button(buttons,text="改名/分类",command=rename).pack(side="left",padx=3)
    ttk.Button(buttons,text="启用/停用",command=toggle).pack(side="left",padx=3);ttk.Button(buttons,text="删除",command=delete).pack(side="left",padx=3)
    def accept():
        result["value"]=(items,[x["id"] for x in items if x.get("active",True) and x["id"] in chosen]);win.destroy()
    ttk.Button(buttons,text="取消",command=win.destroy).pack(side="right");ttk.Button(buttons,text="确定",command=accept).pack(side="right",padx=4)
    parent.wait_window(win)
    return result["value"]
