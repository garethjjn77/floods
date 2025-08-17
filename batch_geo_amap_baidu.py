# batch_geo_amap_baidu.py  ─── 批量地理编码：高德→百度自动切换 ───
import pandas as pd
import requests, time, pathlib, logging, sys
from tqdm import tqdm

# ────────── 1. 用户配置 ──────────
providers = [
    {   # 高德
        "name":  "amap",
        "url":   "https://restapi.amap.com/v3/geocode/geo",
        "keyarg": "key",
        "keys":  ["531f40422d499e154636826edf0e10de","f66cf80e20435587e1b677ede4a63790"],
        "daily_limit": 30000,
        "parse": lambda js: tuple(map(float, js["geocodes"][0]["location"].split(","))),
        "is_ok":  lambda js: js.get("status") == "1" and int(js.get("count", 0)) > 0,
        "is_limit": lambda js: "DAILY_QUERY_OVER_LIMIT" in js.get("info", "")  # 高德超限
    },
    {   # 百度
        "name":  "baidu",
        "url":   "https://api.map.baidu.com/geocoding/v3",
        "keyarg": "ak",
        "keys":  ["4Ud3QZm3zEgtdivLttyO8OLtaeyiJEm0","bWKMDOzLwvUX15hiqrtJz2ml5Oz1aZhW"],
        "daily_limit": 5000,
        # ret_coordtype=gcj02ll ⇒ 直接返回 GCJ-02 坐标
        "extra": {"output": "json", "ret_coordtype": "gcj02ll"},
        "parse": lambda js: (js["result"]["location"]["lng"], js["result"]["location"]["lat"]),
        "is_ok":  lambda js: js.get("status") == 0 and "location" in js.get("result", {}),
        # 百度超限 status=302 或 message 含 “服务已超限”
        "is_limit": lambda js: js.get("status") == 302 or "超限" in js.get("message", "")
    }
]

QPS_INTERVAL = 0.12         # 免费账号 QPS ≤50 ⇒ 1/50 ≈ 0.02；留足余量
MAX_RETRY    = 3
INFILE       = r"D:\OneDrive\research\flood\data\statafile\address_append_water.csv"
OUTFILE      = pathlib.Path(INFILE).with_name("address_append_water_geocoded.csv")
LOGFILE      = pathlib.Path(INFILE).with_name("geocode_error_append.log")
# ────────────────────────────────

# 日调用计数器：provider_idx → key_idx → count
call_cnt = [[0 for _ in p["keys"]] for p in providers]

logging.basicConfig(
    filename=LOGFILE, filemode="a",
    level=logging.INFO,
    format="%(asctime)s  %(levelname)s: %(message)s"
)

def switch(provider_idx, key_idx):
    """返回 (new_provider_idx, new_key_idx)"""
    p_total = len(providers)
    for p_off in range(p_total):
        p_i = (provider_idx + p_off) % p_total
        for k_off in range(len(providers[p_i]["keys"])):
            k_i = (key_idx + k_off) % len(providers[p_i]["keys"]) if p_off == 0 else 0
            if call_cnt[p_i][k_i] < providers[p_i]["daily_limit"]:
                return p_i, k_i
    sys.exit("❌ 所有 Key 当日额度已耗尽")

def geocode(addr, provider_idx, key_idx):
    """调用当前 provider/key；遇到超限时内部切换并返回新索引。成功时返 (lon,lat)。"""
    global call_cnt
    for attempt in range(1, MAX_RETRY + 1):
        provider = providers[provider_idx]
        key      = provider["keys"][key_idx]
        params   = {provider["keyarg"]: key, "address": addr, **provider.get("extra", {})}

        try:
            js = requests.get(provider["url"], params=params, timeout=5).json()
        except Exception as e:
            logging.warning(f"[{addr}] 网络异常 {e}")
            time.sleep(0.8 * attempt)
            continue

        call_cnt[provider_idx][key_idx] += 1

        # 成功解析
        if provider["is_ok"](js):
            return provider_idx, key_idx, provider["parse"](js)

        # 超限 ⇒ 换 key / provider
        if provider["is_limit"](js) or call_cnt[provider_idx][key_idx] >= provider["daily_limit"]:
            provider_idx, key_idx = switch(provider_idx, key_idx)
            logging.info(f"切换到 {providers[provider_idx]['name']} key#{key_idx+1}")
            continue  # 重新请求
        # 其它错误（地址无结果等）直接返回 None
        break
    logging.error(f"解析失败: {addr}")
    return provider_idx, key_idx, None

def main():
    raw = pd.read_csv(INFILE, dtype=str)
    if OUTFILE.exists():
        done = pd.read_csv(OUTFILE, dtype=str)
        raw = raw.merge(done, on=["licensenumber", "address_full"], how="left")
    else:
        raw["longitude"] = ""
        raw["latitude"]  = ""

    pending = raw[raw["longitude"].isna() | (raw["longitude"] == "")].index.tolist()
    if not pending:
        print("✓ 所有地址已完成地理编码")
        return

    p_idx = k_idx = 0
    bar   = tqdm(total=len(pending), ncols=110, desc="Geocoding")

    for i in pending:
        addr = raw.at[i, "address_full"]
        if not addr.strip():
            bar.update(); continue

        p_idx, k_idx, coord = geocode(addr, p_idx, k_idx)
        if coord:
            raw.at[i, "longitude"], raw.at[i, "latitude"] = coord

        bar.set_postfix(
            prov=providers[p_idx]["name"],
            key=k_idx+1,
            used=call_cnt[p_idx][k_idx]
        )
        bar.update()
        time.sleep(QPS_INTERVAL)

        # 即时保存，便于断点续跑
        raw[["licensenumber", "address_full", "longitude", "latitude"]].to_csv(
            OUTFILE, index=False, encoding="utf-8-sig"
        )

    bar.close()
    print(f"✓ 已完成全部解析，结果 → {OUTFILE}")

if __name__ == "__main__":
    main()
