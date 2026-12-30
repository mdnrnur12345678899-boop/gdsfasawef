# main (2).py থেকে আলাদা করা অংশ (রেফারেন্স)।
# এটা একা চলবে না: database, send_message, settings ইত্যাদি মূল ফাইলে আছে।


# ============================================================
# ১. BASE URL
# ============================================================

CUSTOM_API_BASE_URL = "sidbuyermukter-rc.kpc.zero-bot.org"

API_PATH = "/api/v1"

DEFAULT_PUBLIC_BASE = os.environ.get("DEFAULT_PUBLIC_BASE", "https://sidbuyermukter-rc.kpc.zero-bot.org").strip().rstrip("/")

def _with_scheme(value):
    value = (value or "").strip().rstrip("/")
    if not value:
        return ""
    if not re.match(r"^https?://", value, re.I):
        value = "https://" + value
    return value

def get_public_base():
    base = (CUSTOM_API_BASE_URL or bot_settings.get("api_base_url") or os.environ.get("PUBLIC_BASE_URL") or "").strip().rstrip("/")
    if base.endswith(API_PATH):
        base = base[:-len(API_PATH)].rstrip("/")
    if base and "YOUR-DOMAIN" not in base.upper():
        return _with_scheme(base)
    base = _platform_base_from_env()
    if base:
        return base
    if _detected_base:
        return _detected_base
    try:
        with open(_base_cache_file(), "r", encoding="utf-8") as fp:
            cached = fp.read().strip().rstrip("/")
        if cached:
            return cached
    except Exception:
        pass
    if DEFAULT_PUBLIC_BASE:
        return DEFAULT_PUBLIC_BASE
    return _server_ip_base()

def api_base_full():
    return get_public_base() + API_PATH


# ============================================================
# ২. নাম্বার রিকোয়েস্ট - প্রোভাইডার
# ============================================================

STEX_BASE_URL = "https://api.2oo9.cloud/MXS47FLFX0U/tness/@public/api"

stex_http = requests.Session()

def _clean_rid(rid):
    s_ = str(rid or "").strip().replace("+", "")
    if _is_mk_range(s_):          # RC-<digits>: keep the RC- marker, drop trailing X's
        return "RC-" + re.sub(r"(?i)x+$", "", _mk_range_of(s_))
    if _is_sl_range(s_):          # named SL range: only a trailing 'XXX' marker is dropped (SLVN-MEX stays)
        return re.sub(r"(?i)xxx$", "", s_)
    return re.sub(r"(?i)x+$", "", s_)

def _is_mk_range(rid):
    """RC-<digits> (example RC-23276345)  ->  the number comes from MK Network."""
    return bool(re.match(r"(?i)^rc-", str(rid or "").strip()))

def _mk_range_of(rid):
    """RC-23276345 -> 23276345 (the range that MK Network understands)."""
    return re.sub(r"(?i)^rc-", "", str(rid or "").strip()).replace("+", "")

def _is_sl_range(rid):
    """Named SL range such as SLVN-ITA-1 (letters + dash). Digit ranges stay Stex ranges. RC- is MK, never SL."""
    s_ = str(rid or "").strip()
    if _is_mk_range(s_):
        return False
    return bool(re.match(r"(?i)^[a-z]+-", s_))

def fetch_number(rid):
    """ONE entry point for the bot AND the user API.
    SL range (e.g. SLVN-ETH-3)  -> SL provider only.
    Digit range (e.g. 251922)   -> StexSMS only.
    -> (no_plus_number, provider_data) or (None, None)."""
    rid = _clean_rid(rid)
    if not rid:
        return None, None
    if _is_mk_range(rid):
        return mk_fetch(rid)
    if _is_sl_range(rid):
        return sl_fetch(rid)
    return stex_fetch(rid)

def stex_fetch(rid):
    """Take ONE number for `rid` from the provider keys. -> (no_plus_number, provider_data) or (None, None)."""
    rid = _clean_rid(rid)
    keys = list(bot_settings.get("stex_keys", []))
    random.shuffle(keys)
    for k in keys:
        try:
            r = stex_http.post(f"{STEX_BASE_URL}/getnum", json={"rid": rid},
                               headers={"mauthapi": k}, timeout=(3, 8))
            rd = r.json()
            if (rd.get("meta") or {}).get("code") == 200 and rd.get("data"):
                d = rd["data"]
                num = str(d.get("no_plus_number", "")).replace("+", "") or str(d.get("national_number", ""))
                if num:
                    return num, d
        except Exception:
            continue
    return None, None

SL_BASE_URL = os.environ.get("SL_BASE_URL", "http://slvirtualnumber.com").rstrip("/")

def _sl_post_rent(body, api_key):
    """POST /rent. Follows an http->https redirect while KEEPING the POST (a plain redirect would turn it into GET)."""
    url = f"{SL_BASE_URL}/api/v1/developer/rent"
    hdr = {"X-API-KEY": api_key, "Content-Type": "application/json"}
    for _ in range(3):
        r = stex_http.post(url, json=body, headers=hdr, timeout=(3, 8), allow_redirects=False)
        if r.status_code in (301, 302, 303, 307, 308) and r.headers.get("Location"):
            url = urljoin(url, r.headers["Location"])
            continue
        return r
    return r

def _sl_ok(rd):
    if not isinstance(rd, dict):
        return False
    st = str(rd.get("status", "")).lower()
    return st in ("success", "ok", "true") or rd.get("success") is True

def _sl_extract(rd):
    d = rd.get("data")
    if isinstance(d, list) and d:
        d = d[0]
    if not isinstance(d, dict):
        d = dict(rd)
    else:
        d = dict(d)
        for key in ("tag", "rangeTag", "batchTag", "range", "rangePrefix"):
            if key not in d and rd.get(key) not in (None, ""):
                d[key] = rd[key]
    raw = d.get("phoneNumber") or d.get("number") or d.get("phone") or d.get("msisdn") or ""
    return d, re.sub(r"\D", "", str(raw))

def _sl_response_range_matches(data, requested_rid):
    """Reject a provider response explicitly tagged with any different range."""
    found = False
    for key in ("tag", "rangeTag", "batchTag", "range", "rangePrefix"):
        value = data.get(key)
        if value not in (None, ""):
            found = True
            if str(value).strip().upper() != str(requested_rid).strip().upper():
                return False
    # Some SL API versions omit the returned tag. In that case we rely on the
    # exact `tag` sent in the rent request; never try a broad rangePrefix fallback.
    return True

def _sl_bodies(rid):
    if _is_sl_range(rid):
        # Named SL ranges must be requested by their exact batch tag only.
        body = {"service": "ANY (All Services)", "tag": rid}
        iso2 = _sl_iso_from_name(rid)
        if iso2:
            body["countryCode"] = iso2
        return [body]
    body = {"service": "ANY (All Services)", "rangePrefix": rid}
    iso = _sl_iso_for_rid(rid)
    if iso:
        body["countryCode"] = iso
    return [body]

def sl_fetch(rid):
    """Rent ONE number for range `rid` from the SL keys. -> (no_plus_number, provider_data) or (None, None)."""
    rid = _clean_rid(rid)
    keys = list(bot_settings.get("sl_keys", []))
    if not rid:
        return None, None
    if not keys:
        _sl_note_error(rid, "no SL API key added")
        return None, None
    random.shuffle(keys)
    bodies = _sl_bodies(rid)
    order = list(range(len(bodies)))
    w = _SL_WORKING.get("idx")
    if _is_sl_range(rid) and w is not None and w < len(order):
        order.remove(w)
        order.insert(0, w)
    for k in keys:
        for i in order:
            body = bodies[i]
            try:
                r = _sl_post_rent(body, k)
                try:
                    rd = r.json()
                except Exception:
                    _sl_note_error(rid, f"HTTP {r.status_code}, not JSON: {r.text[:150]}")
                    break
                if r.status_code in (401, 403):
                    _sl_note_error(rid, f"HTTP {r.status_code} key rejected: {r.text[:150]}")
                    break
                if _sl_ok(rd):
                    d, num = _sl_extract(rd)
                    if num and _is_sl_range(rid) and not _sl_response_range_matches(d, rid):
                        _sl_note_error(rid, f"SL returned a different range: {d.get('tag') or d.get('rangeTag') or d.get('batchTag') or d.get('range') or d.get('rangePrefix')}")
                        continue
                    if num:
                        if _is_sl_range(rid):
                            _SL_WORKING["idx"] = i
                        national = num
                        for code in sorted(bot_settings.get("premium_flags", {}).keys(), key=len, reverse=True):
                            if num.startswith(code):
                                national = num[len(code):]
                                break
                        return num, {"national_number": national, "country": d.get("country", ""),
                                     "operator": "", "service": d.get("service", ""),
                                     "rental_id": d.get("rentalId", "")}
                _sl_note_error(rid, f"HTTP {r.status_code} body={json.dumps(body)} -> {r.text[:200]}")
            except Exception as e:
                _sl_note_error(rid, f"{type(e).__name__}: {e}")
                break
    return None, None
    if not keys:
        _sl_note_error(rid, "no SL API key added")
        return None, None
    random.shuffle(keys)
    if _is_sl_range(rid):
        # SL doc: batch tag (SLVN-ETH-3) is sent in `tag`; carrier prefix in `rangePrefix`
        iso2 = _sl_iso_from_name(rid)
        b1 = {"service": "ANY (All Services)", "tag": rid}
        if iso2:
            b1["countryCode"] = iso2
        bodies = [b1, {"service": "ANY (All Services)", "tag": rid}]
    else:
        body = {"service": "ANY (All Services)", "rangePrefix": rid}
        iso = _sl_iso_for_rid(rid)
        if iso:
            body["countryCode"] = iso
        bodies = [body]
    for k in keys:
        for body in bodies:
            try:
                r = _sl_post_rent(body, k)
                try:
                    rd = r.json()
                except Exception:
                    _sl_note_error(rid, f"HTTP {r.status_code}, not JSON: {r.text[:150]}")
                    break                                   # bad key/host -> next key
                if str(rd.get("status", "")).lower() == "success" and isinstance(rd.get("data"), dict):
                    d = rd["data"]
                    num = re.sub(r"\D", "", str(d.get("phoneNumber", "")))
                    if num:
                        national = num
                        for code in sorted(bot_settings.get("premium_flags", {}).keys(), key=len, reverse=True):
                            if num.startswith(code):
                                national = num[len(code):]
                                break
                        return num, {"national_number": national, "country": d.get("country", ""),
                                     "operator": "", "service": d.get("service", ""),
                                     "rental_id": d.get("rentalId", "")}
                _sl_note_error(rid, f"HTTP {r.status_code} body={json.dumps(body)} -> {r.text[:200]}")
            except Exception as e:
                _sl_note_error(rid, f"{type(e).__name__}: {e}")
                break                                       # timeout/network -> next key
    return None, None

MK_BASE_URL = os.environ.get("MK_BASE_URL", "https://v1mknetwork.com/api/v3/public").rstrip("/")

def _mk_headers(key):
    return {"mknetwork-key": key, "Content-Type": "application/json"}

def mk_fetch(rid):
    """Take ONE number for `RC-<digits>` from the MK keys. -> (no_plus_number, provider_data) or (None, None)."""
    rng = re.sub(r"\D", "", _mk_range_of(rid))
    if not rng:
        _mk_note_error(rid, "empty range after RC-")
        return None, None
    keys = list(bot_settings.get("mk_keys", []))
    if not keys:
        _mk_note_error(rid, "no MK API key added")
        return None, None
    random.shuffle(keys)
    for k in keys:
        try:
            r = stex_http.post(f"{MK_BASE_URL}/getnum/number", json={"range": rng + "XXX"},
                               headers=_mk_headers(k), timeout=(3, 8))
            try:
                rd = r.json()
            except Exception:
                _mk_note_error(rid, f"HTTP {r.status_code}, not JSON: {r.text[:150]}")
                continue
            d = rd.get("data") if isinstance(rd, dict) else None
            if r.status_code == 200 and (rd.get("meta") or {}).get("code") == 200 and isinstance(d, dict):
                num = re.sub(r"\D", "", str(d.get("full_number") or d.get("number") or ""))
                req_id = str(d.get("request_id") or "")
                if num and req_id:
                    with _mk_lock:
                        mk_requests[req_id] = {"number": num, "key": k, "time": time.time(), "seen": []}
                    national = num
                    for code in sorted(bot_settings.get("premium_flags", {}).keys(), key=len, reverse=True):
                        if num.startswith(code):
                            national = num[len(code):]
                            break
                    op = str(d.get("operator") or "")
                    return num, {"national_number": national, "country": d.get("country", ""),
                                 "operator": "" if op.lower() == "other" else op,
                                 "service": "", "request_id": req_id}
            _mk_note_error(rid, f"HTTP {r.status_code} -> {str(rd)[:200]}")
        except Exception as e:
            _mk_note_error(rid, f"{type(e).__name__}: {e}")
            continue
    return None, None

def register_nexor_number(num, uid, service="", country=""):
    d = re.sub(r"\D", "", str(num))
    if not d:
        return
    nexor_assigned[d] = {"uid": uid, "time": time.time()}
    old = nexor_log.get(d, {})
    nexor_log[d] = {"num": "+" + d, "service": service or old.get("service", ""),
                    "country": country or old.get("country", ""), "given": time.time(),
                    "otp": False}
    stex_assigned_numbers[d] = uid
    api_mark_dirty()

def register_ivas_number(num, uid, service="", country=""):
    d = re.sub(r"\D", "", str(num))
    if not d:
        return
    now = time.time()
    for k in [k for k, m in list(ivas_assigned.items()) if now - float(m.get("time", 0)) > IVAS_ASSIGN_TTL]:
        ivas_assigned.pop(k, None)
    ivas_assigned[d] = {"uid": uid, "time": now}
    old = ivas_log.get(d, {})
    ivas_log[d] = {"num": "+" + d, "service": service or old.get("service", ""),
                   "country": country or old.get("country", ""), "given": now, "otp": False}
    stex_assigned_numbers[d] = uid
    api_mark_dirty()


# ============================================================
# ৩. নাম্বার রিকোয়েস্ট - ইউজার API (/getnum)
# ============================================================

def _env(code, status, data=None, message="", http=None):
    body = {"meta": {"code": code, "status": status}, "data": data, "message": message,
            "rid": uuid.uuid4().hex[:12]}
    resp = jsonify(body)
    if http is None:
        http = code if code in (400, 401, 403, 404, 429) else 200
    resp.status_code = http
    return resp

def _out_of_stock(msg="out of stock"):
    # same shape as StexSMS: meta.code 2946 / status not_found / data null
    return _env(2946, "not_found", None, msg, http=200)

def _api_auth():
    key = (request.headers.get("mauthapi") or request.headers.get("X-API-Key")
           or request.args.get("key") or request.args.get("api_key") or "").strip()
    uid = api_key_index.get(key) if key else None
    if not uid:
        return None, _env(401, "unauthorized", None, "invalid or missing API key")
    if is_user_banned(uid):
        return None, _env(403, "forbidden", None, "account banned")
    if not get_user(uid).get("api_enabled", False):
        return None, _env(403, "forbidden", None, "API access is disabled for this account")
    return uid, None

def _api_rate_for(rid):
    """Rate per OTP. No manual range stock needed: any range the provider can give works."""
    if IS_CHILD or global_rate_on():
        return float(bot_settings.get("otp_reward", 0.0))
    for r, p in bot_settings.get("api_ranges", {}).items():          # optional manual override
        if _clean_rid(r) == rid:
            return float(p)
    for srv, cnts in bot_settings.get("stex_services", {}).items():   # same rate as the bot service
        for cnt, ranges in cnts.items():
            if any(_clean_rid(x) == rid for x in ranges):
                rate = bot_settings.get("stex_service_rates", {}).get(srv, {}).get(cnt)
                if rate is not None:
                    return float(rate)
    return float(bot_settings.get("otp_reward", 0.0))

def _sl_range_price(rid):
    # Explicit SL range price always wins for SL allocations, even when the
    # global reward switch is enabled.
    for r, p in bot_settings.get("sl_ranges", {}).items():
        if str(r).strip().upper() == str(rid).strip().upper():
            return float(p)
    return float(bot_settings.get("otp_reward", 0.0))

def _api_take_local(rid, uid):
    """Take one number from the admin's uploaded stock for the API.
    -> (digits, provider_like_dict, rate, is_nexor) or (None, None, 0, False)"""
    global total_uploaded_stats
    with _api_lock:
        cands = []
        for b_id, b in number_batches.items():
            for idx, n in enumerate(b.get("numbers", [])):
                dg = re.sub(r"\D", "", n["num"])
                if dg.startswith(rid) and uid not in n.get("used_by", []):
                    cands.append((b_id, idx, dg))
        if not cands:
            return None, None, 0.0, False
        b_id, idx, dg = random.choice(cands)
        b = number_batches[b_id]
        n_obj = b["numbers"][idx]
        n_obj["shares"] += 1
        n_obj.setdefault("used_by", []).append(uid)
        if n_obj["shares"] >= bot_settings.get("num_share", 1):
            used_numbers_list.append(n_obj["num"])
            b["numbers"] = [x for x in b["numbers"] if x is not n_obj]
        is_nexor = b.get("provider") == "nexor"
        is_ivas = b.get("provider") == "ivas"
        if is_ivas:
            rate = float(bot_settings.get("ivas_rate", 0.0))
            is_nexor = "ivas"
        elif is_nexor:
            rate = float(bot_settings.get("nexor_rate", 0.0))
        elif IS_CHILD or global_rate_on():
            rate = float(bot_settings.get("otp_reward", 0.0))
        else:
            rate = float(b.get("rate", bot_settings.get("otp_reward", 0.0)))
        national = dg
        for code in sorted(bot_settings.get("premium_flags", {}).keys(), key=len, reverse=True):
            if dg.startswith(code):
                national = dg[len(code):]
                break
        info = {"national_number": national, "country": b.get("country", ""), "operator": "", "service": b.get("service", "")}
    return dg, info, rate, is_nexor

@health_check_web.route(API_PATH + "/getnum", methods=["POST", "GET", "OPTIONS"])
def api_getnum():
    if request.method == "OPTIONS":
        return _env(200, "ok")
    global total_assigned_stats
    uid, err = _api_auth()
    if err: return err
    body = request.get_json(silent=True, force=True)
    if not isinstance(body, dict):
        body = {}
    rid = _clean_rid(body.get("rid") or body.get("range") or request.args.get("rid")
                     or request.args.get("range") or request.form.get("rid"))
    callback = str(body.get("callback_url") or request.args.get("callback_url") or "").strip()
    if not rid or not re.fullmatch(r"[A-Za-z0-9_\-:.]{1,64}", rid):
        return _env(400, "bad_request", None, "'rid' (range digits, no XXX) is required")
    if callback and not is_public_url(callback):
        return _env(400, "bad_request", None, "callback_url must be a public http(s) URL")
    # Number sources for the API (in order):
    #   1) uploaded stock (incl. Nexor files) whose number starts with rid
    #   2) SL range (SLVN-xxx-n) -> SL API | digit range -> StexSMS API (no cross fallback)
    if _is_mk_range(rid):
        # RC-<digits> -> MK Network only
        if not re.sub(r"\D", "", _mk_range_of(rid)):
            return _env(400, "bad_request", None, "'rid' needs the range digits after RC-")
        num, d = fetch_number(rid)
        if not num:
            return _out_of_stock()
        price = _api_rate_for(_mk_range_of(rid))
        is_nexor = False
    elif _is_sl_range(rid):
        # SL range (SLVN-xxx-n) -> SL API only
        num, d = fetch_number(rid)
        if not num:
            reason = ""
            if time.time() - SL_LAST_ERROR.get("time", 0) < 15:
                reason = " | SL: " + SL_LAST_ERROR.get("msg", "")[:120]
            return _out_of_stock("out of stock" + reason)
        price = _sl_range_price(rid)
        is_nexor = False
    else:
        # digit range -> uploaded stock first, then StexSMS only
        num, d, price, is_nexor = _api_take_local(rid, uid)
        if not num:
            num, d = fetch_number(rid)
            if not num:
                return _out_of_stock()
            price = _api_rate_for(rid)
            is_nexor = False
    with _api_lock:
        stex_assigned_numbers[num] = uid
        assigned_number_rates[num] = price
        if _is_sl_range(rid):
            sl_assigned_numbers.add(re.sub(r"\D", "", str(num)))
        api_numbers[num] = {"uid": uid, "range": rid, "rate": price, "time": time.time(), "callback": callback,
                            "provider": "mk" if _is_mk_range(rid) else ("sl" if _is_sl_range(rid) else "stex")}
        total_assigned_stats += 1
    if is_nexor == "ivas":
        register_ivas_number(num, uid, d.get("service", ""), d.get("country", ""))
    elif is_nexor:
        register_nexor_number(num, uid, d.get("service", ""), d.get("country", ""))
    api_mark_dirty()
    threading.Thread(target=_notify_number, args=(uid, num, rid, price), daemon=True).start()
    country = d.get("country") or ""
    if not country:
        cname = get_flag_info_html("+" + num, return_full_name=True)
        country = cname if cname and cname != "+" + num else ""
    return _env(200, "ok", {
        "full_number": "+" + num,
        "national_number": d.get("national_number", ""),
        "no_plus_number": num,
        "country": country,
        "operator": d.get("operator", "")}, "number allocated")


# ============================================================
# ৪. OTP ফাস্ট রিসিভ - লিসেনার
# ============================================================

POLL_INTERVAL = 1.0                      # seconds between provider polls

_poll_pool = ThreadPoolExecutor(max_workers=16)

_fetch_pool = ThreadPoolExecutor(max_workers=16)

def _poll_stex_key(api_key):
    try:
        res = stex_http.get(f"{STEX_BASE_URL}/success-otp", headers={"mauthapi": api_key}, timeout=(3, 6))
        rd = res.json()
    except Exception:
        return
    if (rd.get("meta") or {}).get("code") != 200:
        return
    items = (rd.get("data") or {}).get("otps") or []
    for item in reversed(items):          # oldest first
        try:
            if isinstance(item, dict):
                item.setdefault("provider", "stex")
            _handle_sms_item(item)
        except Exception as e:
            print(f"SMS item error: {e}")

def global_sms_listener():
    while True:
        t0 = time.time()
        try:
            keys = list(bot_settings.get("stex_keys", []))
            futs = [_poll_pool.submit(_poll_stex_key, k) for k in keys]   # all keys in PARALLEL
            for f in futs:
                try:
                    f.result(timeout=15)
                except Exception:
                    pass
        except Exception as e:
            print(f"Listener error: {e}")
        time.sleep(max(0.2, POLL_INTERVAL - (time.time() - t0)))

SL_POLL_INTERVAL = 2.0

SL_MONITOR_LIMIT = 100

def _poll_sl_key(api_key):
    try:
        r = stex_http.get(f"{SL_BASE_URL}/api/v1/developer/otp-monitor",
                          params={"limit": SL_MONITOR_LIMIT}, headers={"X-API-KEY": api_key}, timeout=(3, 8))
        rd = r.json()
    except Exception:
        return
    if str(rd.get("status", "")).lower() != "success":
        return
    items = rd.get("data") or []
    for it in sorted(items, key=lambda x: _parse_iso_ms(x.get("receivedAt"))):   # oldest first
        try:
            msg = str(it.get("fullSms") or "")
            if not msg:
                continue
            ts = _parse_iso_ms(it.get("receivedAt"))
            _traffic_note("sl", it.get("phoneNumber"), msg, ts,
                          rng=str(it.get("tag") or it.get("rangeTag") or it.get("batchTag") or it.get("range") or ""))
            _handle_sms_item({"number": it.get("phoneNumber"), "message": msg, "time": ts,
                              "otp_id": f"SL{it.get('rentalId', '')}{ts}", "provider": "sl"})
        except Exception as e:
            print(f"SL item error: {e}")

def sl_listener():
    while True:
        t0 = time.time()
        try:
            keys = list(bot_settings.get("sl_keys", []))
            futs = [_poll_pool.submit(_poll_sl_key, k) for k in keys]      # all keys in PARALLEL
            for f in futs:
                try:
                    f.result(timeout=20)
                except Exception:
                    pass
        except Exception as e:
            print(f"SL listener error: {e}")
        time.sleep(max(0.5, SL_POLL_INTERVAL - (time.time() - t0)))

MK_POLL_INTERVAL = 3.0

MK_NUMBER_TTL = 15 * 60

def _mk_ts_ms(m):
    v = m.get("received_at_iso")
    if v:
        return _parse_iso_ms(v)
    try:
        from datetime import timezone as _mk_tz
        dt = datetime.strptime(str(m.get("received_at") or ""), "%Y-%m-%d %H:%M:%S").replace(tzinfo=_mk_tz.utc)
        return int(dt.timestamp() * 1000)
    except Exception:
        return int(time.time() * 1000)

def _poll_mk_batch(api_key, ids):
    try:
        r = stex_http.post(f"{MK_BASE_URL}/check/status",
                           json={"request_ids": [int(i) if str(i).isdigit() else i for i in ids]},
                           headers=_mk_headers(api_key), timeout=(3, 8))
        rd = r.json()
    except Exception:
        return
    if r.status_code != 200 or (rd.get("meta") or {}).get("code") != 200:
        return
    for res in (rd.get("data") or {}).get("results") or []:
        rid_ = str(res.get("request_id"))
        entry = mk_requests.get(rid_)
        if entry is None:
            continue
        msgs = res.get("messages") or []
        if not msgs and res.get("otp_code"):
            msgs = [{"sms_id": f"{rid_}-{res.get('otp_code')}", "otp_code": res.get("otp_code"),
                     "full_sms": res.get("full_sms", ""), "received_at_iso": "", "seq": 1}]
        for m in sorted(msgs, key=lambda x: x.get("seq", 0)):          # oldest first
            sid = str(m.get("sms_id") or "")
            if not sid or sid in entry["seen"]:
                continue
            text = str(m.get("full_sms") or m.get("otp_code") or "")
            if text:
                try:
                    _handle_sms_item({"number": entry["number"], "message": text, "time": _mk_ts_ms(m),
                                      "otp_id": f"MK{sid}", "provider": "mk"})
                except Exception as e:
                    print(f"MK item error: {e}")
                    continue
            entry["seen"].append(sid)
        if str(res.get("status", "")).lower() in ("expired", "not_found"):
            with _mk_lock:
                mk_requests.pop(rid_, None)

def mk_listener():
    while True:
        t0 = time.time()
        try:
            now = time.time()
            groups = {}
            for rid_, e in list(mk_requests.items()):
                if now - float(e.get("time", 0)) > MK_NUMBER_TTL + 60:
                    with _mk_lock:
                        mk_requests.pop(rid_, None)
                    continue
                groups.setdefault(e.get("key"), []).append(rid_)
            futs = []
            for k, ids in groups.items():
                for i in range(0, len(ids), 100):                      # MK: max 100 ids per call
                    futs.append(_poll_pool.submit(_poll_mk_batch, k, ids[i:i + 100]))
            for f in futs:
                try:
                    f.result(timeout=20)
                except Exception:
                    pass
        except Exception as e:
            print(f"MK listener error: {e}")
        time.sleep(max(0.5, MK_POLL_INTERVAL - (time.time() - t0)))

NEXOR_BASE_URL = os.environ.get("NEXOR_BASE_URL", "https://nexor-iprn.com").rstrip("/")

NEXOR_POLL_INTERVAL = 3.0

NEXOR_ACTIVE_TTL = 15 * 60       # keep polling a number for 15 minutes after it was given out

def _parse_iso_ms(value):
    try:
        v = str(value).replace("Z", "+00:00")
        return int(datetime.fromisoformat(v).timestamp() * 1000)
    except Exception:
        return int(time.time() * 1000)

def _poll_nexor_number(digits):
    meta = nexor_assigned.get(digits)
    if not meta:
        return
    assigned_ms = int(float(meta.get("time", 0)) * 1000)
    for key in list(bot_settings.get("nexor_keys", [])):
        try:
            r = stex_http.get(f"{NEXOR_BASE_URL}/api/sms/message", params={"number": digits},
                              headers={"Authorization": f"Bearer {key}"}, timeout=(3, 6))
        except Exception:
            continue
        if r.status_code == 200:
            try:
                d = r.json()
            except Exception:
                return
            msg_text = str(d.get("msg") or "")
            if not msg_text:
                return
            ts = _parse_iso_ms(d.get("date"))
            if ts < assigned_ms - 15000:      # message that arrived before the number was given out
                return
            if digits in nexor_log:
                nexor_log[digits]["otp"] = True
            _handle_sms_item({"number": digits, "message": msg_text, "time": ts,
                              "otp_id": f"NX{digits}{ts}", "provider": "nexor"})
            return
        if r.status_code in (404, 429):
            return                              # no message yet / rate limited

def nexor_listener():
    while True:
        t0 = time.time()
        try:
            if bot_settings.get("nexor_keys") and nexor_assigned:
                now = time.time()
                for dgt in [k for k, m in list(nexor_assigned.items()) if now - float(m.get("time", 0)) > NEXOR_ACTIVE_TTL]:
                    nexor_assigned.pop(dgt, None)
                futs = [_poll_pool.submit(_poll_nexor_number, dgt) for dgt in list(nexor_assigned)]
                for f in futs:
                    try:
                        f.result(timeout=20)
                    except Exception:
                        pass
        except Exception as e:
            print(f"Nexor listener error: {e}")
        time.sleep(max(0.5, NEXOR_POLL_INTERVAL - (time.time() - t0)))

def _ivas_key():
    k = str(bot_settings.get("ivas_key") or "").strip()
    if not k:
        k = secrets.token_hex(12)
        bot_settings["ivas_key"] = k
        save_db()
    return k

def _ivas_ingest(items):
    n = 0
    for it in items[:200]:
        if not isinstance(it, dict):
            continue
        num = _digits(it.get("number"))
        msg = str(it.get("message") or "").strip()
        if not num or not msg:
            continue
        try:
            ts = int(float(it.get("time"))) if it.get("time") else int(time.time() * 1000)
        except Exception:
            ts = int(time.time() * 1000)
        if ts < 10 ** 11:                  # seconds -> ms
            ts *= 1000
        if num in ivas_log:
            ivas_log[num]["otp"] = True
        _poll_pool.submit(_handle_sms_item, {
            "number": num, "message": msg, "time": ts, "service": str(it.get("service") or ""),
            "otp_id": f"IV{num}{ts}", "provider": "ivas"})
        n += 1
    return n

@health_check_web.route("/ivas/push", methods=["POST", "OPTIONS"])
def ivas_push():
    if request.method == "OPTIONS":
        return ("", 204)
    body = request.get_json(silent=True) or {}
    key = str(body.get("key") or request.headers.get("X-Key") or "")
    if not key or not hmac.compare_digest(key, _ivas_key()):
        return jsonify({"ok": False, "error": "bad key"}), 401
    items = body.get("items") if isinstance(body.get("items"), list) else [body]
    return jsonify({"ok": True, "accepted": _ivas_ingest(items)})


# ============================================================
# ৫. OTP প্রসেস ও ডেলিভারি
# ============================================================

def extract_otp_code(text):
    clean_text = re.sub(r'[\u200B-\u200D\uFEFF]', '', str(text))

    # 1. Multi-part OTPs (e.g. 123-456 or 809-761)
    multi_part = re.search(r'(\d{3}[-\s]+\d{3})|(\d{2}[-\s]+\d{2}[-\s]+\d{2})', clean_text)
    if multi_part:
        # হাইফেন (-) থাকলে সেটা রেখে দিবে, কিন্তু স্পেস থাকলে মুছে একসাথে করে দিবে
        return multi_part.group(0).replace(" ", "")

    # 2. Keyword-based extraction
    otp_keywords = ['code', 'is', 'otp', 'pin', 'verification', 'auth', 'কোড', 'رمز', 'your code']
    keywords_pattern = '|'.join(otp_keywords)
    keyword_match = re.search(rf'(?:{keywords_pattern})\s*(?:is|:|-|=)?\s*([a-z0-9]{{4,10}})', clean_text, re.I)
    if keyword_match and keyword_match.group(1).isdigit():
        return keyword_match.group(1)
        
    keyword_match_rev = re.search(rf'([a-z0-9]{{4,10}})\s*(?:is your|is the|কোড)', clean_text, re.I)
    if keyword_match_rev and keyword_match_rev.group(1).isdigit():
        return keyword_match_rev.group(1)

    # 3. Google OTP
    g_match = re.search(r'G-(\d{6})', clean_text, re.IGNORECASE)
    if g_match: return g_match.group(1)

    # 4. Digit sequences fallback
    digit_matches = re.findall(r'(?<!\d)\d{4,8}(?!\d)', clean_text)
    if digit_matches: return digit_matches[0]

    return None

def claim_processed_otp(number, otp, legacy_ids=()):
    """Atomically suppress the same number+OTP, even when two listeners see it."""
    clean_number = re.sub(r"\D", "", str(number))
    clean_otp = str(otp).strip()
    if not clean_number or not clean_otp:
        return False
    unique_id = f"OTP_{clean_number}_{clean_otp}"
    with _otp_claim_lock:
        # Accept the identifiers written by older versions too.  Without this
        # migration check, the first restart after the fix could replay an OTP
        # that was already stored as PANEL_/VOLTX_/YESMS_/STEX_/POLL_ data.
        old_suffix = f"_{clean_number}_{clean_otp}"
        if (
            unique_id in processed_otps
            or any(str(item) == f"{clean_number}_{clean_otp}" or str(item).endswith(old_suffix)
                   for item in processed_otps)
            or any(item in processed_otps for item in legacy_ids)
        ):
            return False
        processed_otps.add(unique_id)
        # Do not clear the whole set: that caused old provider messages to be
        # delivered again whenever the set crossed the previous limit.
        if len(processed_otps) > 10000:
            processed_otps.pop()
        return True

def _digits(x):
    return re.sub(r"\D", "", str(x or ""))

def _same_number(a, b):
    a, b = _digits(a), _digits(b)
    if not a or not b:
        return False
    return a == b or (len(a) >= 8 and len(b) >= 8 and (a.endswith(b[-8:]) or b.endswith(a[-8:])))

def _find_api_number(num):
    clean = re.sub(r"\D", "", str(num))
    if not clean:
        return None
    if clean in api_numbers:
        return clean, api_numbers[clean]
    if len(clean) >= 8:
        for n, meta in api_numbers.items():
            if n.endswith(clean[-8:]) or clean.endswith(n[-8:]):
                return n, meta
    return None

def _find_otp_owner(num):
    """Who owns this number?  API numbers first (exact), then bot sessions."""
    try:
        with _api_lock:
            found = _find_api_number(num)
        if found and found[1].get("uid") is not None:
            return found[1]["uid"]
    except Exception:
        pass
    for uid, sd in list(user_active_sessions.items()):
        for n in sd.get("nums", []):
            if _same_number(n, num):
                return uid
    for n, o in list(stex_assigned_numbers.items()):
        if _same_number(n, num):
            return o
    return None

def _handle_sms_item(item):
    num = _digits(item.get("number"))
    if not num:
        return
    msg_text = str(item.get("message", ""))
    provider = str(item.get("provider") or "")
    try:
        _traffic_note(provider or "stex", num, msg_text, item.get("time"))
    except Exception:
        pass
    # ignore very old hits (e.g. after a restart) - never replay history
    try:
        ts = item.get("time")
        if ts and (time.time() * 1000 - float(ts)) > API_NUMBER_TTL * 1000:
            return
    except Exception:
        pass
    otp = extract_otp_code(msg_text)
    if not otp:
        m = re.search(r"\d{3,8}", msg_text)
        otp = m.group(0) if m else str(item.get("otp_id") or "CODE")
    otp = str(otp)
    if not claim_processed_otp(num, otp):
        return

    app_name = detect_service(msg_text) or str(item.get("service") or "").strip() or "Stex Service"

    # ---- 1) FASTEST PATH: hand the OTP to the owner / API waiters first ----
    owner_id = _find_otp_owner(num)
    if owner_id is not None:
        try:
            api_on_otp(num, owner_id, otp, msg_text, app_name, provider)
        except Exception as api_exc:
            print(f"API OTP hook error: {api_exc}")

    # ---- 2) cards (inbox + forward groups) ----
    char, iso = get_flag_and_code(num)
    app_full_name, prem_app_html = get_service_info_html(app_name, msg_text)
    display_num = f"+{num}"
    masked = mask_number(display_num)
    lang = detect_language(msg_text)
    lang_name = LANG_MAP.get(lang, "English") if 'LANG_MAP' in globals() else lang.replace("#", "")
    fw_rng = _fw_range_from_number(num)
    fw_card = build_fw_card(app_full_name or app_name, fw_rng, otp, msg_text, prem_app_html, get_flag_info_html(display_num))
    _fw_mark(otp)
    _fw_mark_number(num)
    threading.Thread(target=_forward_card_to_groups, args=(fw_card, otp), daemon=True).start()
    threading.Thread(target=_forward_otp_groups, args=(display_num, otp, prem_app_html, lang_name, iso), daemon=True).start()

    if owner_id is not None:
        inbox_msg = render_body_text(f"{get_flag_info_html(display_num)} {iso} | {prem_app_html} {display_num} | 💬 {lang_name}")
        inbox_kb = [[{"text": f"{otp}", "icon_custom_emoji_id": "5353022963132174959", "copy_text": {"text": otp}, "style": "success"}]]
        reward = (get_number_rate(num) if re.sub(r"\D", "", str(num)) in sl_assigned_numbers
                  else (float(bot_settings.get("otp_reward", 0.0)) if IS_CHILD else get_number_rate(num)))
        if reward > 0:
            update_balance(owner_id, reward)
            inbox_kb.append([{"text": f"Added {reward} tk", "icon_custom_emoji_id": "5420396762189831222", "callback_data": "ignore", "style": "primary"}])
        send_message(owner_id, inbox_msg, reply_markup={"inline_keyboard": inbox_kb})
        bump_otp_counters(owner_id)
        pay_referral_commission(owner_id)
    save_db()

def api_on_otp(num, owner_id, otp, msg_text, app_name, provider=""):
    """Called by the SMS listener the moment an OTP arrives for an owned number.
    The OTP goes to EVERY place the number is linked to:
      - API  : /otp (long-poll), /success-otp and the callback_url (webhook)
      - Bot  : the user's inbox (sent by the caller)
    A number taken inside the bot (not through the API) is also written to the owner's API log,
    so an API-enabled user can read it from /success-otp or /otp?number=... too."""
    with _api_lock:
        found = _find_api_number(num)
        if found and found[1].get("uid") != owner_id:
            return
        if found:
            n, meta = found
        else:
            if not get_user(owner_id).get("api_enabled", False):
                return
            n, meta = _digits(num), {"range": "", "callback": ""}
        ts = int(time.time() * 1000)
        entry = {"otp_id": f"{n}{ts}", "number": n, "otp": str(otp), "message": str(msg_text),
                 "service": app_name, "range": meta.get("range", ""), "provider": provider or "", "time": ts}
        log = api_otp_log.setdefault(str(owner_id), [])
        log.insert(0, entry)
        del log[50:]
        api_hits.appendleft({"range": meta.get("range", ""), "sid": str(app_name).title(),
                             "message": re.sub(r"\d{4,}", lambda m: "*" * len(m.group(0)), str(msg_text)),
                             "time": ts})
        cb = meta.get("callback")
    with _otp_cv:
        _otp_cv.notify_all()          # wakes every waiting /otp?wait= request instantly
    api_mark_dirty()
    if cb:
        payload = {"event": "otp", **{k: entry[k] for k in ("otp_id", "number", "otp", "message", "service", "range", "provider", "time")}}
        threading.Thread(target=_post_webhook, args=(cb, payload), daemon=True).start()

def _post_webhook(url, payload):
    try:
        if not is_public_url(url):
            return
        requests.post(url, json=payload, timeout=5, allow_redirects=False)
    except Exception as e:
        print(f"API webhook error: {e}")

def _log_entry_for(uid, number, since_ms):
    n = re.sub(r"\D", "", str(number))
    for e in api_otp_log.get(str(uid), []):
        if e["time"] >= since_ms and (e["number"] == n or (len(n) >= 8 and e["number"].endswith(n[-8:]))):
            return e
    return None

@health_check_web.route(API_PATH + "/otp", methods=["GET", "OPTIONS"])
def api_otp_for_number():
    if request.method == "OPTIONS":
        return _env(200, "ok")
    uid, err = _api_auth()
    if err: return err
    number = re.sub(r"\D", "", request.args.get("number") or request.args.get("num") or "")
    if not number:
        return _env(400, "bad_request", None, "'number' is required")
    try:
        wait = max(0, min(int(request.args.get("wait", 0) or 0), API_LONGPOLL_MAX))
    except ValueError:
        wait = 0
    end = time.time() + wait
    while True:
        with _api_lock:
            found = _find_api_number(number)
            owns = bool(found and found[1].get("uid") == uid)
            since = int(found[1]["time"] * 1000) - 2000 if owns else 0
            e = _log_entry_for(uid, number, since)
        if e:
            return _env(200, "ok", {k: e.get(k, "") for k in ("number", "otp", "message", "service", "range", "provider", "time")}, "ok")
        if not owns:
            return _env(404, "not_found", None, "unknown or expired number")
        rem = end - time.time()
        if rem <= 0:
            return _env(200, "waiting", None, "number active, OTP not received yet", http=200)
        with _otp_cv:
            _otp_cv.wait(timeout=min(rem, 1.0))

@health_check_web.route(API_PATH + "/success-otp", methods=["GET", "OPTIONS"])
def api_success_otp():
    if request.method == "OPTIONS":
        return _env(200, "ok")
    uid, err = _api_auth()
    if err: return err
    with _api_lock:
        items = [{"otp_id": e["otp_id"], "number": e["number"], "message": e["message"],
                  "time": e["time"], "otp": e["otp"], "service": e["service"]}
                 for e in api_otp_log.get(str(uid), [])]
    return _env(200, "ok", {"cached": False, "otps": items}, "ok")


# ============================================================
# ৬. BROADCAST
# ============================================================

def broadcast_copymessage(from_chat_id, msg_id):
    success = 0
    failed = 0
    users = list(all_known_users)
    
    # 🌟 Dedicated Connection Pool for Broadcast (Fixes Port Exhaustion & Network Lag)
    b_session = requests.Session()
    url = f"{BASE_URL}/copyMessage"
    
    for user_id in users:
        payload = {"chat_id": user_id, "from_chat_id": from_chat_id, "message_id": msg_id}
        try:
            res = b_session.post(url, json=payload, timeout=5).json()
            if res.get("ok"): success += 1
            else: failed += 1
        except:
            failed += 1
        time.sleep(0.035) # Safe speed (28 msgs/sec) to prevent Telegram Ban
        
    send_message(from_chat_id, render_body_text(f"📢 <b>Broadcast Completed!</b>\n✅ Success: {success}\n❌ Failed: {failed}\n👥 Total Sent: {len(users)}"))

def _finalize_batch_upload(chat_id, rate):
    global total_uploaded_stats
    country = temp_data[chat_id]["country"]
    service = temp_data[chat_id]["service"]
    raw_numbers = temp_data[chat_id]["numbers"]
    
    clean_nums = []
    for num in raw_numbers:
        num = num.strip()
        if num:
            if not num.startswith('+'): num = '+' + num
            clean_nums.append(num)
    
    batch_id = str(uuid.uuid4())[:8]
    number_batches[batch_id] = {
        "filename": temp_data[chat_id]["filename"], 
        "service": service, 
        "country": country, 
        "rate": rate,
        "provider": temp_data[chat_id].get("provider", ""),
        "numbers": [{"num": n, "shares": 0, "used_by": []} for n in clean_nums]
    }
    total_uploaded_stats += len(clean_nums)
    save_db()
    
    app_full_name, prem_app_html = get_service_info_html(service)
    prem_flag_html = get_flag_info_html(clean_nums[0]) if clean_nums else f"{PEM['world']} "
    
    broadcast_txt = f"➖➖➖➖➖➖➖➖\n《 NEW NUMBERS 》\n➖➖➖➖➖➖➖➖\n{prem_flag_html} {country} {prem_app_html} {service}\n➖➖➖➖➖➖➖➖\n📤 Total Added: <b>{len(clean_nums)}</b>\n💰 Reward: <b>{rate} TK</b>\n➖➖➖➖➖➖➖➖\nUse /start to get your numbers!"
    broadcast_txt = render_body_text(broadcast_txt)
    
    send_message(chat_id, render_body_text(f"{PEM['ok']} Numbers added to local stock with {rate} TK rate! Starting broadcast..."))
    
    def simple_broadcast(txt):
        b_session = requests.Session()
        url = f"{BASE_URL}/sendMessage"
        for u_id in list(all_known_users):
            try:
                b_session.post(url, json={"chat_id": u_id, "text": txt, "parse_mode": "HTML", "disable_web_page_preview": True}, timeout=5)
            except: pass
            time.sleep(0.035)
    threading.Thread(target=simple_broadcast, args=(broadcast_txt,)).start()
    
    user_states.pop(chat_id, None)
    temp_data.pop(chat_id, None)

def _forward_card_to_groups(card_text, otp=None):
    """RANGE GROUPS: full 'New Otp receive' card (bot OTPs + provider console)."""
    bot_url = f"https://t.me/{BOT_USERNAME}" if BOT_USERNAME else ""
    for rg in list(bot_settings.get("range_groups", [])):
        try:
            txt = _FW_CL_RE.sub(lambda m: m.group(1) if rg.get("show_country") else "", card_text)
            kb = []
            if bot_url:
                kb.append([{"text": "Bot", "url": bot_url, "style": "primary"}])
            if not _group_throttle(rg["chat_id"]):
                continue
            send_message(rg["chat_id"], txt, reply_markup=({"inline_keyboard": kb} if kb else None))
        except Exception as ex:
            print(f"range group card error: {ex}")

def _forward_otp_groups(display_num, otp, app_html, lang_name, iso=""):
    """OTP GROUPS: ONLY the OTPs that arrive in the bot, compact style (no console):
       🇨🇲 CM | 📘 237TGZ936 | 💬 English   + one copy button with the OTP."""
    groups = list(bot_settings.get("fw_groups", []))
    if not groups:
        return
    try:
        if not iso:
            iso = get_flag_and_code(display_num)[1]
        msg_text = render_body_text(f"{get_flag_info_html(display_num)} {iso} | {app_html} {mask_number(display_num)} | 💬 {lang_name}")
    except Exception as ex:
        print(f"otp group build error: {ex}")
        return
    for fw in groups:
        try:
            kb = [[{"text": f"{otp}", "icon_custom_emoji_id": "5296369303661067030", "copy_text": {"text": otp}, "style": "success"}]]
            temp_row = []
            styles = ["danger", "success", "primary"]
            for i, btn in enumerate(fw.get("buttons", [])):
                b_obj = {"text": btn["text"], "url": btn["url"], "style": styles[i % 3]}
                if "icon_custom_emoji_id" in btn:
                    b_obj["icon_custom_emoji_id"] = btn["icon_custom_emoji_id"]
                temp_row.append(b_obj)
                if len(temp_row) == 2:
                    kb.append(temp_row)
                    temp_row = []
            if temp_row:
                kb.append(temp_row)
            if not _group_throttle(fw["chat_id"]):
                continue
            send_message(fw["chat_id"], msg_text, reply_markup={"inline_keyboard": kb})
        except Exception as ex:
            print(f"otp group send error: {ex}")
