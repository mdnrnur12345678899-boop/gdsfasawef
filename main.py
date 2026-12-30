import requests
import time
import json
import os
import uuid
import threading
import random
import re
import hmac
import html
import pyotp
import sys
import subprocess
import atexit
import signal
import shutil
from collections import Counter 
from concurrent.futures import ThreadPoolExecutor
from bs4 import BeautifulSoup
from datetime import datetime, timedelta
from urllib.parse import urljoin
from flask import Flask, Response
from requests.adapters import HTTPAdapter

# ==========================================================================
# ✏️ EDIT HERE  (code-level settings)
# --------------------------------------------------------------------------
# CUSTOM_API_BASE_URL : আপনার নিজের Base URL এখানে বসান (domain only, path ছাড়া)।
#                       উদাহরণ: "https://api.yourdomain.com"
#                       খালি ("") রাখলে Admin Panel / auto-detect ব্যবহার হবে।
# API_PATH            : API-র path prefix. ডিফল্ট "/api/v1"
#                       Final API Base = CUSTOM_API_BASE_URL + API_PATH
# ==========================================================================
CUSTOM_API_BASE_URL = os.environ.get("CUSTOM_API_BASE_URL", "").strip()
API_PATH = "/api/v1"

# Portable local database.  The complete database is kept in one JSON file,
def _resolve_data_file():
    env_path = os.environ.get("BOT_DATA_FILE", "").strip()
    if env_path:
        return os.path.abspath(env_path)
    script_dir = os.path.dirname(os.path.abspath(__file__))
    script_file = os.path.join(script_dir, "bot_data.json")
    cwd_file = os.path.abspath("bot_data.json")
    if os.path.isfile(script_file):
        return script_file
    if os.path.isfile(cwd_file):
        return cwd_file
    for env_dir in (os.environ.get("RENDER_DISK_PATH", "").strip(), os.environ.get("DATA_DIR", "").strip(), "/var/data", "/data"):
        if env_dir and os.path.isdir(env_dir) and os.access(env_dir, os.W_OK):
            return os.path.join(os.path.abspath(env_dir), "bot_data.json")
    return script_file

DATA_FILE = _resolve_data_file()
_local_db_lock = threading.RLock()
_sync_lock = threading.RLock()

class _Increment:
    def __init__(self, amount):
        self.amount = amount

class _ServerTimestamp:
    pass

class _Snapshot:
    def __init__(self, doc_id, data=None):
        self.id = str(doc_id)
        self._data = data
        self.exists = data is not None
    def to_dict(self):
        return dict(self._data or {})

class _Document:
    def __init__(self, store, collection, doc_id):
        self.store, self.collection, self.doc_id = store, collection, str(doc_id)
    def get(self):
        with _local_db_lock:
            return _Snapshot(self.doc_id, self.store.get(self.collection, {}).get(self.doc_id))
    def set(self, data, merge=False):
        with _local_db_lock:
            bucket = self.store.setdefault(self.collection, {})
            current = bucket.get(self.doc_id, {}) if merge else {}
            bucket[self.doc_id] = _merge_local(current, data)
            _write_local_db()
    def update(self, data):
        return self.set(data, merge=True)

class _Query:
    def __init__(self, store, collection, items=None):
        self.store, self.collection = store, collection
        self.items = items
    def where(self, field, op, value):
        rows = self._rows()
        if op == ">" : rows = [(i, d) for i, d in rows if d.get(field, 0) > value]
        elif op == "==" : rows = [(i, d) for i, d in rows if d.get(field) == value]
        return _Query(self.store, self.collection, rows)
    def order_by(self, field, direction="ASCENDING"):
        rows = self._rows()
        rows.sort(key=lambda x: x[1].get(field, 0) or 0, reverse=direction == "DESCENDING")
        return _Query(self.store, self.collection, rows)
    def without(self, ids):
        return _Query(self.store, self.collection, [(i, d) for i, d in self._rows() if i not in ids])
    def limit(self, count):
        return _Query(self.store, self.collection, self._rows()[:count])
    def _rows(self):
        if self.items is not None: return list(self.items)
        return list(self.store.get(self.collection, {}).items())
    def stream(self):
        return [_Snapshot(i, d) for i, d in self._rows()]
    def select(self, _fields):
        return self

class _Collection(_Query):
    def document(self, doc_id):
        return _Document(self.store, self.collection, doc_id)

class _Batch:
    def __init__(self, store):
        self.store, self.operations = store, []
    def update(self, doc, data):
        self.operations.append((doc, data))
    def commit(self):
        for doc, data in self.operations: doc.update(data)

def _merge_local(current, data):
    result = dict(current or {})
    for key, value in (data or {}).items():
        if isinstance(value, _Increment):
            result[key] = result.get(key, 0) + value.amount
        elif isinstance(value, _ServerTimestamp):
            result[key] = datetime.now().isoformat()
        else:
            result[key] = value
    return result

def _json_default(obj):
    if isinstance(obj, (set, frozenset, tuple)):
        return list(obj)
    if isinstance(obj, datetime):
        return obj.isoformat()
    if isinstance(obj, bytes):
        return obj.decode("utf-8", errors="replace")
    return str(obj)

def _fsync_dir(directory):
    try:
        fd = os.open(directory, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except Exception:
        pass

def _write_local_db():
    with _local_db_lock:
        directory = os.path.dirname(os.path.abspath(DATA_FILE))
        os.makedirs(directory, exist_ok=True)
        temp_file = DATA_FILE + ".tmp"
        with open(temp_file, "w", encoding="utf-8") as fp:
            json.dump(local_db_store, fp, ensure_ascii=False, separators=(",", ":"), default=_json_default)
            fp.flush()
            os.fsync(fp.fileno())
        os.replace(temp_file, DATA_FILE)
        _fsync_dir(directory)

def _try_read_json_dict(path):
    with open(path, "r", encoding="utf-8") as fp:
        value = json.load(fp)
    if not isinstance(value, dict):
        raise ValueError("Database root is not a JSON object")
    return value

def _load_local_db():
    # সব ডেটা শুধু DATA_FILE (bot_data.json) এ থাকে; আলাদা কোনো backup কপি তৈরি হয় না।
    path = DATA_FILE
    if not os.path.exists(path):
        old_bak = DATA_FILE + ".bak"       # আগের ভার্সনের ফাইল, শুধু একবার পড়ার জন্য
        if not os.path.exists(old_bak):
            return {}
        path = old_bak
    try:
        return _try_read_json_dict(path)
    except Exception as exc:
        # খালি ডেটা দিয়ে চালু হলে পুরনো ফাইল মুছে যেত, তাই বট থেমে যাবে।
        raise SystemExit(f"❌ Could not read {path}: {exc}\n"
                         "ফাইলটি অক্ষত রাখা হয়েছে। ভালো একটি bot_data.json backup দিয়ে replace করে আবার চালু করুন।")

local_db_store = _load_local_db()
DATA_FILE_EXISTED = os.path.isfile(DATA_FILE)
if not DATA_FILE_EXISTED and local_db_store:
    DATA_FILE_EXISTED = True
    with open(DATA_FILE, "w", encoding="utf-8") as _fp:
        json.dump(local_db_store, _fp, ensure_ascii=False)

class _LocalDB:
    def collection(self, name):
        return _Collection(local_db_store, name)
    def batch(self):
        return _Batch(local_db_store)
    def export_bytes(self):
        _sync_fs()   # মেমোরির সর্বশেষ ডেটা আগে ফাইলে লেখা হয়
        with _local_db_lock:
            return json.dumps(local_db_store, ensure_ascii=False, indent=2, default=_json_default).encode("utf-8")
    def import_bytes(self, raw):
        parsed = json.loads(raw.decode("utf-8") if isinstance(raw, bytes) else raw)
        if not isinstance(parsed, dict):
            raise ValueError("Backup must contain a JSON object")
        if "settings" not in parsed and "users" not in parsed:
            raise ValueError("This is not a bot_data.json backup")
        with _local_db_lock:
            local_db_store.clear()
            local_db_store.update(parsed)
            _write_local_db()

db = _LocalDB()
# These two small helpers preserve the old counter/timestamp call sites while
# using only the local JSON database implementation above.
local_ops = type("LocalOperations", (), {
    "Increment": _Increment,
    "SERVER_TIMESTAMP": _ServerTimestamp()
})

# Config
IS_CHILD = os.environ.get("BOT_ROLE") == "child"
CHILD_BOT_ID = os.environ.get("CHILD_BOT_ID", "")
def _read_token():
    t = (os.environ.get("BOT_TOKEN") or "9210447166:AAGkB638VH9S2VpdaBb9SKtt2hiv5pnAW68").strip()
    if not t:
        p = os.path.join(os.path.dirname(os.path.abspath(__file__)), "bot_token.txt")
        if os.path.isfile(p):
            with open(p, encoding="utf-8") as fp:
                t = fp.read().strip()
    return t
TOKEN = _read_token()
if not TOKEN:
    raise SystemExit("❌ BOT_TOKEN not set!")

BASE_URL = f"https://api.telegram.org/bot{TOKEN}"
FILE_URL = f"https://api.telegram.org/file/bot{TOKEN}/"

OWNER_ID = int(os.environ.get("CHILD_ADMIN_ID", "8280457872")) if IS_CHILD else 8280457872
BOT_USERNAME = ""

# ==========================================
# Render Health-Check (Flask + Waitress)
# 🌟 The mini-app system has been fully removed - this Flask app is kept only
# to bind $PORT so Render's health check considers the service alive.
# ==========================================
health_check_web = Flask(__name__)

@health_check_web.route("/")
@health_check_web.route("/healthz")
@health_check_web.route("/api/healthz")
def _health_check():
    try:
        base = get_public_base()
    except Exception:
        base = ""
    return Response(f"API Working ✅\nBase URL: {base}{API_PATH}\n", mimetype="text/plain; charset=utf-8")

def start_health_check_server():
    if IS_CHILD:
        port = int(os.environ.get("CHILD_PORT", 10110))
        bind_host = "0.0.0.0"
    else:
        port = int(os.environ.get("PORT") or os.environ.get("SERVER_PORT") or 10110)
        bind_host = "0.0.0.0"
    try:
        from waitress import serve
        serve(health_check_web, host=bind_host, port=port, threads=256, connection_limit=2000, channel_timeout=120)
    except ImportError:
        health_check_web.run(host=bind_host, port=port)

# ==========================================
# Country metadata (ISO -> name, calling code) + Premium Emoji Database
# ==========================================

COUNTRY_META = {
    "AC": ("Ascension Island", "247"), "AD": ("Andorra", "376"), "AE": ("United Arab Emirates", "971"),
    "AF": ("Afghanistan", "93"), "AG": ("Antigua and Barbuda", "1"), "AI": ("Anguilla", "1"),
    "AL": ("Albania", "355"), "AM": ("Armenia", "374"), "AO": ("Angola", "244"),
    "AR": ("Argentina", "54"), "AS": ("American Samoa", "1"), "AT": ("Austria", "43"),
    "AU": ("Australia", "61"), "AW": ("Aruba", "297"), "AX": ("Aland Islands", "358"),
    "AZ": ("Azerbaijan", "994"), "BA": ("Bosnia and Herzegovina", "387"), "BB": ("Barbados", "1"),
    "BD": ("Bangladesh", "880"), "BE": ("Belgium", "32"), "BF": ("Burkina Faso", "226"),
    "BG": ("Bulgaria", "359"), "BH": ("Bahrain", "973"), "BI": ("Burundi", "257"),
    "BJ": ("Benin", "229"), "BL": ("Saint Barthélemy", "590"), "BM": ("Bermuda", "1"),
    "BN": ("Brunei", "673"), "BO": ("Bolivia", "591"), "BQ": ("Caribbean Netherlands", "599"),
    "BR": ("Brazil", "55"), "BS": ("Bahamas", "1"), "BT": ("Bhutan", "975"),
    "BW": ("Botswana", "267"), "BY": ("Belarus", "375"), "BZ": ("Belize", "501"),
    "CA": ("Canada", "1"), "CC": ("Cocos Islands", "61"), "CD": ("DR Congo", "243"),
    "CF": ("Central African Republic", "236"), "CG": ("Congo", "242"), "CH": ("Switzerland", "41"),
    "CI": ("Cote d'Ivoire", "225"), "CK": ("Cook Islands", "682"), "CL": ("Chile", "56"),
    "CM": ("Cameroon", "237"), "CN": ("China", "86"), "CO": ("Colombia", "57"),
    "CR": ("Costa Rica", "506"), "CU": ("Cuba", "53"), "CV": ("Cabo Verde", "238"),
    "CW": ("Curaçao", "599"), "CX": ("Christmas Island", "61"), "CY": ("Cyprus", "357"),
    "CZ": ("Czechia", "420"), "DE": ("Germany", "49"), "DJ": ("Djibouti", "253"),
    "DK": ("Denmark", "45"), "DM": ("Dominica", "1"), "DO": ("Dominican Republic", "1"),
    "DZ": ("Algeria", "213"), "EC": ("Ecuador", "593"), "EE": ("Estonia", "372"),
    "EG": ("Egypt", "20"), "EH": ("Western Sahara", "212"), "ER": ("Eritrea", "291"),
    "ES": ("Spain", "34"), "ET": ("Ethiopia", "251"), "FI": ("Finland", "358"),
    "FJ": ("Fiji", "679"), "FK": ("Falkland Islands", "500"), "FM": ("Micronesia", "691"),
    "FO": ("Faroe Islands", "298"), "FR": ("France", "33"), "GA": ("Gabon", "241"),
    "GB": ("United Kingdom", "44"), "GD": ("Grenada", "1"), "GE": ("Georgia", "995"),
    "GF": ("French Guiana", "594"), "GG": ("Guernsey", "44"), "GH": ("Ghana", "233"),
    "GI": ("Gibraltar", "350"), "GL": ("Greenland", "299"), "GM": ("Gambia", "220"),
    "GN": ("Guinea", "224"), "GP": ("Guadeloupe", "590"), "GQ": ("Equatorial Guinea", "240"),
    "GR": ("Greece", "30"), "GT": ("Guatemala", "502"), "GU": ("Guam", "1"),
    "GW": ("Guinea-Bissau", "245"), "GY": ("Guyana", "592"), "HK": ("Hong Kong", "852"),
    "HN": ("Honduras", "504"), "HR": ("Croatia", "385"), "HT": ("Haiti", "509"),
    "HU": ("Hungary", "36"), "ID": ("Indonesia", "62"), "IE": ("Ireland", "353"),
    "IL": ("Israel", "972"), "IM": ("Isle of Man", "44"), "IN": ("India", "91"),
    "IO": ("British Indian Ocean Territory", "246"), "IQ": ("Iraq", "964"), "IR": ("Iran", "98"),
    "IS": ("Iceland", "354"), "IT": ("Italy", "39"), "JE": ("Jersey", "44"),
    "JM": ("Jamaica", "1"), "JO": ("Jordan", "962"), "JP": ("Japan", "81"),
    "KE": ("Kenya", "254"), "KG": ("Kyrgyzstan", "996"), "KH": ("Cambodia", "855"),
    "KI": ("Kiribati", "686"), "KM": ("Comoros", "269"), "KN": ("Saint Kitts and Nevis", "1"),
    "KP": ("North Korea", "850"), "KR": ("South Korea", "82"), "KW": ("Kuwait", "965"),
    "KY": ("Cayman Islands", "1"), "KZ": ("Kazakhstan", "7"), "LA": ("Laos", "856"),
    "LB": ("Lebanon", "961"), "LC": ("Saint Lucia", "1"), "LI": ("Liechtenstein", "423"),
    "LK": ("Sri Lanka", "94"), "LR": ("Liberia", "231"), "LS": ("Lesotho", "266"),
    "LT": ("Lithuania", "370"), "LU": ("Luxembourg", "352"), "LV": ("Latvia", "371"),
    "LY": ("Libya", "218"), "MA": ("Morocco", "212"), "MC": ("Monaco", "377"),
    "MD": ("Moldova", "373"), "ME": ("Montenegro", "382"), "MF": ("Saint Martin (French part)", "590"),
    "MG": ("Madagascar", "261"), "MH": ("Marshall Islands", "692"), "MK": ("North Macedonia", "389"),
    "ML": ("Mali", "223"), "MM": ("Myanmar", "95"), "MN": ("Mongolia", "976"),
    "MO": ("Macao", "853"), "MP": ("Northern Mariana Islands", "1"), "MQ": ("Martinique", "596"),
    "MR": ("Mauritania", "222"), "MS": ("Montserrat", "1"), "MT": ("Malta", "356"),
    "MU": ("Mauritius", "230"), "MV": ("Maldives", "960"), "MW": ("Malawi", "265"),
    "MX": ("Mexico", "52"), "MY": ("Malaysia", "60"), "MZ": ("Mozambique", "258"),
    "NA": ("Namibia", "264"), "NC": ("New Caledonia", "687"), "NE": ("Niger", "227"),
    "NF": ("Norfolk Island", "672"), "NG": ("Nigeria", "234"), "NI": ("Nicaragua", "505"),
    "NL": ("Netherlands", "31"), "NO": ("Norway", "47"), "NP": ("Nepal", "977"),
    "NR": ("Nauru", "674"), "NU": ("Niue", "683"), "NZ": ("New Zealand", "64"),
    "OM": ("Oman", "968"), "PA": ("Panama", "507"), "PE": ("Peru", "51"),
    "PF": ("French Polynesia", "689"), "PG": ("Papua New Guinea", "675"), "PH": ("Philippines", "63"),
    "PK": ("Pakistan", "92"), "PL": ("Poland", "48"), "PM": ("Saint Pierre and Miquelon", "508"),
    "PR": ("Puerto Rico", "1"), "PS": ("Palestine", "970"), "PT": ("Portugal", "351"),
    "PW": ("Palau", "680"), "PY": ("Paraguay", "595"), "QA": ("Qatar", "974"),
    "RE": ("Réunion", "262"), "RO": ("Romania", "40"), "RS": ("Serbia", "381"),
    "RU": ("Russia", "7"), "RW": ("Rwanda", "250"), "SA": ("Saudi Arabia", "966"),
    "SB": ("Solomon Islands", "677"), "SC": ("Seychelles", "248"), "SD": ("Sudan", "249"),
    "SE": ("Sweden", "46"), "SG": ("Singapore", "65"), "SH": ("Saint Helena", "290"),
    "SI": ("Slovenia", "386"), "SJ": ("Svalbard and Jan Mayen", "47"), "SK": ("Slovakia", "421"),
    "SL": ("Sierra Leone", "232"), "SM": ("San Marino", "378"), "SN": ("Senegal", "221"),
    "SO": ("Somalia", "252"), "SR": ("Suriname", "597"), "SS": ("South Sudan", "211"),
    "ST": ("Sao Tome and Principe", "239"), "SV": ("El Salvador", "503"), "SX": ("Sint Maarten", "1"),
    "SY": ("Syria", "963"), "SZ": ("Eswatini", "268"), "TA": ("Tristan da Cunha", "290"),
    "TC": ("Turks and Caicos Islands", "1"), "TD": ("Chad", "235"), "TG": ("Togo", "228"),
    "TH": ("Thailand", "66"), "TJ": ("Tajikistan", "992"), "TK": ("Tokelau", "690"),
    "TL": ("Timor-Leste", "670"), "TM": ("Turkmenistan", "993"), "TN": ("Tunisia", "216"),
    "TO": ("Tonga", "676"), "TR": ("Turkey", "90"), "TT": ("Trinidad and Tobago", "1"),
    "TV": ("Tuvalu", "688"), "TW": ("Taiwan", "886"), "TZ": ("Tanzania", "255"),
    "UA": ("Ukraine", "380"), "UG": ("Uganda", "256"), "US": ("United States", "1"),
    "UY": ("Uruguay", "598"), "UZ": ("Uzbekistan", "998"), "VA": ("Vatican City", "39"),
    "VC": ("Saint Vincent and the Grenadines", "1"), "VE": ("Venezuela", "58"), "VG": ("British Virgin Islands", "1"),
    "VI": ("US Virgin Islands", "1"), "VN": ("Vietnam", "84"), "VU": ("Vanuatu", "678"),
    "WF": ("Wallis and Futuna", "681"), "WS": ("Samoa", "685"), "XK": ("Kosovo", "383"),
    "YE": ("Yemen", "967"), "YT": ("Mayotte", "262"), "ZA": ("South Africa", "27"),
    "ZM": ("Zambia", "260"), "ZW": ("Zimbabwe", "263"),
}

# ==========================================
PEM = {
    "ok": '<tg-emoji emoji-id="5352694861990501856">✅</tg-emoji>',
    "no": '<tg-emoji emoji-id="5420130255174145507">❌</tg-emoji>',
    "warn": '<tg-emoji emoji-id="5336944168944047463">⚠️</tg-emoji>',
    "admin": '<tg-emoji emoji-id="5353032893096567467">📊</tg-emoji>',
    "user": '<tg-emoji emoji-id="5352861489541714456">👤</tg-emoji>',
    "file": '<tg-emoji emoji-id="5352721946054268944">📁</tg-emoji>',
    "rocket": '<tg-emoji emoji-id="5352597830089347330">🚀</tg-emoji>',
    "graph": '<tg-emoji emoji-id="5352877703043258544">📊</tg-emoji>',
    "money": '<tg-emoji emoji-id="5348469219761626211">💸</tg-emoji>',
    "gift": '<tg-emoji emoji-id="5420396762189831222">🎁</tg-emoji>',
    "msg": '<tg-emoji emoji-id="5337302974806922068">💬</tg-emoji>',
    "gear": '<tg-emoji emoji-id="5420155432272438703">⚙️</tg-emoji>',
    "link": '<tg-emoji emoji-id="5420517437885943844">🔗</tg-emoji>',
    "trash": '<tg-emoji emoji-id="5422557736330106570">🗑</tg-emoji>',
    "upload": '<tg-emoji emoji-id="5353001161878182134">📤</tg-emoji>',
    "world": '<tg-emoji emoji-id="5336972142066047577">🌐</tg-emoji>',
    "lock": '<tg-emoji emoji-id="5353022963132174959">🔐</tg-emoji>',
    "phone": '<tg-emoji emoji-id="5337132498965010628">📱</tg-emoji>',
    "num": '<tg-emoji emoji-id="5352862640592949843">🔢</tg-emoji>',
    "pin": '<tg-emoji emoji-id="5352922460897452503">📍</tg-emoji>',
    "star": '<tg-emoji emoji-id="5352552689983067014">✨</tg-emoji>',
    "hi": '<tg-emoji emoji-id="5353027129250453493">👋</tg-emoji>',
    # 🌟 Added from NewsEmoji pack
    "gold": '<tg-emoji emoji-id="5440539497383087970">🥇</tg-emoji>',
    "silver": '<tg-emoji emoji-id="5447203607294265305">🥈</tg-emoji>',
    "bronze": '<tg-emoji emoji-id="5453902265922376865">🥉</tg-emoji>',
    "crown": '<tg-emoji emoji-id="5217822164362739968">👑</tg-emoji>',
    "celebrate": '<tg-emoji emoji-id="5461151367559141950">🎉</tg-emoji>',
    "info": '<tg-emoji emoji-id="5334544901428229844">ℹ️</tg-emoji>',
    "search": '<tg-emoji emoji-id="5231012545799666522">🔍</tg-emoji>',
    "refresh": '<tg-emoji emoji-id="5375338737028841420">🔄</tg-emoji>',
    "new": '<tg-emoji emoji-id="5382357040008021292">🆕</tg-emoji>',
    "top": '<tg-emoji emoji-id="5415655814079723871">🔝</tg-emoji>',
    "fire": '<tg-emoji emoji-id="5424972470023104089">🔥</tg-emoji>',
    "check": '<tg-emoji emoji-id="5206607081334906820">✔️</tg-emoji>',
    "idea": '<tg-emoji emoji-id="5422439311196834318">💡</tg-emoji>',
    "calendar": '<tg-emoji emoji-id="5413879192267805083">🗓</tg-emoji>'
}

GLOBAL_BODY_EMOJIS = {
    "➖": "5870818207383686839", "🚫": "5334807341109908955", "😒": "5334763399299506604",
    "🖥": "5334880948259427772", "🌐": "5334590977837403844", "🌟": "5337102391244263212",
    "🕓": "5336983442125001376", "⌛": "5337172996211648018", "💬": "5337302974806922068",
    "🔐": "5337255927735163754", "🍏": "5337132498965010628", "❔": "5336850036145823599",
    "⚠️": "5336944168944047463", "🔥": "5337267511261960341", "💸": "5348469219761626211",
    "🥚": "5348390922507817684", "👨‍⚖": "5334763399299506604", "🐁": "5348494358205207761",
    "🧻": "5348486915026884464", "⚗": "5346311574221000149", "🛴": "5348075478634766440",
    "📊": "5353032893096567467", "🔢": "5352862640592949843", "👤": "5352861489541714456",
    "📁": "5352721946054268944", "🚀": "5352597830089347330", "💎": "5352838545826420397",
    "📍": "5352922460897452503", "👋": "5353027129250453493", "✅": "5352694861990501856",
    "1️⃣": "5352651766288652742", "2️⃣": "5355186458418257716", "3️⃣": "5352867219028091093",
    "4️⃣": "5352566657216714037", "5️⃣": "5353086880835474989", "6️⃣": "5354859211975071385",
    "7️⃣": "5352859127309707652", "8️⃣": "5352957533600389988", "9️⃣": "5353060913463204207",
    "🔤": "5352727417842606016", "📣": "5352980533150259581", "📤": "5353001161878182134",
    "✨": "5352552689983067014", "🔹": "5352638632278660622", "🎙": "5355102594886833928",
    "💴": "5352985330628730418", "📅": "5352585194295564660", "📴": "5352974971167611327",
    "✏️": "5395444784611480792", "📱": "5337132498965010628", "🔗": "5420517437885943844",
    "❌": "5420130255174145507", "⚙️": "5420155432272438703", "🫂": "5420145051336485498",
    "➕": "5420323438508155202", "🗑": "5422557736330106570", "🎁": "5420396762189831222",
    "➤": "5420618897898381296", "🏢": "5420156334215565595", "💳": "5190899075968441286",
    "📝": "5192739271886282680", "🛡": "5190447043545438788", "🤝": "5192805934073685937",
    "💰": "5190576863226933563", "👀": "5190645917711114179", "🕹": "5193100774988617665",
    "🟢": "5192812028632274956", "🧪": "5190781475468915802", "🎨": "5190751148704833975",
    "📂": "5257969839313526622", "🌍": "5780471598922337683", "📌": "5318986077455795572",
    "📢": "5789428375261023681", "🆔": "5352862640592949843", "📈": "5352877703043258544",
    "🔔": "5352980533150259581", "🏦": "5348469219761626211", "🧾": "5192739271886282680",
    "👨‍⚖️": "5334763399299506604", "🔍": "5463352748751753567",
    "🔑": "5197288647275071607",
    # 🌟 Added from NewsEmoji pack - only new emoji chars, existing ones kept as-is
    "🙂": "5461117441612462242", "⚡️": "5456140674028019486", "☄️": "5224607267797606837",
    "🛍": "5229064374403998351", "⛔️": "5260293700088511294", "❗️": "5274099962655816924",
    "‼️": "5440660757194744323", "⁉️": "5314504236132747481", "❓": "5436113877181941026",
    "💭": "5467538555158943525", "🔼": "5449683594425410231", "🔽": "5447183459602669338",
    "🕯": "5451882707875276247", "📉": "5246762912428603768", "✔️": "5206607081334906820",
    "🆒": "5222079954421818267", "🥸": "5391112412445288650", "🤡": "5269531045165816230",
    "🫦": "5395444514028529554", "💵": "5409048419211682843", "💱": "5402186569006210455",
    "▶️": "5264919878082509254", "🔴": "5411225014148014586", "➡️": "5416117059207572332",
    "💥": "5276032951342088188", "🎤": "5224736245665511429", "🤫": "5431609822288033666",
    "👎": "5449875686837726134", "🗣️": "5460795800101594035", "©": "5323442290708985472",
    "ℹ️": "5334544901428229844", "👍": "5337080053119336309", "⏸": "5359543311897998264",
    "💯": "5341498088408234504", "🔄": "5375338737028841420", "🔝": "5415655814079723871",
    "🆕": "5382357040008021292", "🔜": "5440621591387980068", "⭐️": "5438496463044752972",
    "👑": "5217822164362739968", "🔖": "5222444124698853913", "✉️": "5253742260054409879",
    "🔒": "5296369303661067030", "😮": "5303479226882603449", "📎": "5305265301917549162",
    "🎮": "5361741454685256344", "🔈": "5388632425314140043", "⬇️": "5406745015365943482",
    "☀️": "5402477260982731644", "🌧": "5399913388845322366", "🌛": "5449569374065152798",
    "❄️": "5449449325434266744", "🌈": "5409109841538994759", "💧": "5393512611968995988",
    "🗓": "5413879192267805083", "💡": "5422439311196834318", "🥇": "5440539497383087970",
    "🥈": "5447203607294265305", "🥉": "5453902265922376865", "🎵": "5463107823946717464",
    "🆓": "5406756500108501710", "🚨": "5395695537687123235", "🏠": "5416041192905265756",
    "🚩": "5460755126761312667", "🎉": "5461151367559141950"
}

DEFAULT_CUSTOM_MESSAGES = {
    "start": {"text": "╔═══════════╗\n       📊 NUMBER BOT\n╚═══════════╝\n🚀 Welcome to Number & OTP Service\n━━━━━━━━━━━━\n✅ Choose an option below\nto continue using the bot.\n━━━━━━━━━━━━\n💎 Premium OTP Service", "buttons": []},
    "get_number": {"text": f"{PEM['pin']} Select a service:", "buttons": []},
    "select_country": {"text": f"📌 Select a country for {{service}}:", "buttons": []}, 
    "refer": {"text": f"➖➖➖➖➖➖➖\n« {PEM['gift']} REFER & EARN »\n➖➖➖➖➖➖➖\n{PEM['link']} YOUR LINK:\n<code>{{ref_link}}</code>\n➖➖➖➖➖➖➖\n{PEM['user']} TOTAL REFERS: <b>{{total_ref}}</b>\n➖➖➖➖➖➖➖\n{PEM['money']} PER REFER: <b>{{ref_reward}} TK</b>\n➖➖➖➖➖➖➖", "buttons": []},
    "withdrawal": {"text": "➖➖➖➖➖➖➖\n《 😒 WITHDRAWAL 》\n➖➖➖➖➖➖➖\n👋 Total Otp: {total_otp}\n➖➖➖➖➖➖➖\n🫂 Total Reffer :{total_ref}\n➖➖➖➖➖➖➖\n📅 BALANCE: {bal}৳\n➖➖➖➖➖➖➖\n🔐 MINIMUM: {min_w} ৳\n➖➖➖➖➖➖➖\nSELECT METHOD:", "buttons": []},
    "support": {"text": f"{PEM['msg']} Contact us for any help:", "buttons": []}
}

_init_users = local_db_store.get("users", {}) if isinstance(local_db_store, dict) else {}
_init_bal = round(sum(float(v.get("balance", 0.0) or 0.0) for v in _init_users.values() if isinstance(v, dict)), 4)
print(f"✅ Local database ready: {DATA_FILE} (users={len(_init_users)}, total_balance={_init_bal})")
if not DATA_FILE_EXISTED:
    with _local_db_lock:
        _write_local_db()
    print("🆕 New data file created because no backup was found.")
    if os.environ.get("RENDER") and not os.environ.get("BOT_DATA_FILE"):
        print("⚠️ WARNING: Running on Render without a persistent disk / BOT_DATA_FILE! Restart/redeploy will reset bot_data.json to 0.")
else:
    print("♻️ Existing data file found; it will be used as-is.")

bot_settings = {
    "admins": [OWNER_ID],
    "fw_groups": [], 
    "otp_link": "https://t.me/your_otp_group",
    "withdraw_on": True,
    "min_withdraw": 30.0,
    "otp_reward": 0.1,
    "refer_reward": 0.2,
    "ref_commission": 0.0,
    "weekly_reset_at": 0,
    "cooldown": 10,
    "num_req": 3,
    "num_share": 1, 
    "support_link": "https://t.me/your_support",
    "w_methods": ["bKash", "Nagad"],
    "w_group": "", 
    
    "fj_on": False,
    "fj_channels": [], 
    "stex_keys": [], 
    "stex_console_only": False,
    "sl_keys": [],
    "mk_keys": [],
    "api_base_url": "",
    "api_ranges": {},
    "sl_ranges": {},
    "nexor_keys": [],
    "nexor_rate": 0.0,
    "ivas_key": "",
    "ivas_rate": 0.0,
    "api_groups": [],
    "agents": {},
    "agent_gate_on": True,
    "range_groups": [],
    "guard_data": {},
    "child_bots": {},
    "rate_global": True,   # True = OTP REWARD (TGZ Control) is used for EVERYTHING
    "stex_services": {},
    "stex_service_rates": {},
    "premium_flags": {
        "1": {"char": "🇺🇸", "iso": "US", "name": "United States", "id": "5913463998522592692"},
        "880": {"char": "🇧🇩", "iso": "BD", "name": "Bangladesh", "id": "5911365056594973179"},
        "91": {"char": "🇮🇳", "iso": "IN", "name": "India", "id": "5913754823643107921"},
        "92": {"char": "🇵🇰", "iso": "PK", "name": "Pakistan", "id": "5913705895375672082"},
        "44": {"char": "🇬🇧", "iso": "GB", "name": "United Kingdom", "id": "5913443365499703513"}
    },
    "premium_apps": {
        # 🌟 Expanded from the Premium_App.txt pack the admin provided, so OTP
        # cards show a real premium icon for every common service instead of
        # the generic 📱 fallback. Keys match SERVICE_SMS_KEYWORDS where one
        # exists (so incoming SMS text auto-detects them); others are matched
        # directly against a manually configured service name.
        "FACEBOOK": {"char": "📘", "id": "5334807341109908955", "name": "Facebook"},
        "WHATSAPP": {"char": "💬", "id": "5334759662677957452", "name": "WhatsApp"},
        "TELEGRAM": {"char": "✈️", "id": "5337010556253543833", "name": "Telegram"},
        "IMO": {"char": "💭", "id": "5337155807752524558", "name": "Imo"},
        "INSTAGRAM": {"char": "📸", "id": "5334868205091459431", "name": "Instagram"},
        "APPLE": {"char": "🍎", "id": "5334637951894722661", "name": "Apple"},
        "GOOGLE": {"char": "🔍", "id": "5335010201005231986", "name": "Google"},
        "MICROSOFT": {"char": "🪟", "id": "5334880948259427772", "name": "Microsoft"},
        "TEAMS": {"char": "🧑‍🤝‍🧑", "id": "5334590977837403844", "name": "Teams"},
        "TIKTOK": {"char": "🎵", "id": "5339213256001102461", "name": "Tiktok"},
        "BKASH": {"char": "🏦", "id": "5348469219761626211", "name": "Bkash"},
        "ROCKET": {"char": "🚀", "id": "5346042941196507141", "name": "Rocket"},
        "BYBIT": {"char": "📈", "id": "5348372939479751825", "name": "Bybit"},
        "BINANCE": {"char": "💱", "id": "5348212415077064131", "name": "Binance"},
        "MELBET": {"char": "🌟", "id": "5337102391244263212", "name": "Melbet"},
        "SNAPCHAT": {"char": "👻", "id": "5359441366554255082", "name": "Snapchat"},
        "UBER": {"char": "🚗", "id": "5298715455316303708", "name": "Uber"},
        "PAYPAL": {"char": "💵", "id": "5776103539872896061", "name": "PayPal"},
        "DISCORD": {"char": "🎬", "id": "5116246243646898866", "name": "Discord"},
        "AMAZON": {"char": "🌟", "id": "4995019580536524226", "name": "Amazon"},
        "VIBER": {"char": "💜", "id": "5463060437572528782", "name": "Viber"},
        "LINKEDIN": {"char": "💼", "id": "6224222994265279792", "name": "Linkedin"},
        "LINE": {"char": "🔒", "id": "5399818044866327279", "name": "Line"},
        "WECHAT": {"char": "🌟", "id": "5782757599560602950", "name": "Wechat"},
        "TWITTER": {"char": "🐦", "id": "5215726959056662534", "name": "Twitter"},
        "REDDIT": {"char": "👽", "id": "4992421103847604984", "name": "Reddit"},
        "PINTEREST": {"char": "📌", "id": "5346103513120258857", "name": "Pinterest"},
        "TWITCH": {"char": "🎮", "id": "5233333563306301418", "name": "Twitch"},
        "ZOOM": {"char": "📹", "id": "5881799193219043268", "name": "Zoom"},
        "SIGNAL": {"char": "💬", "id": "5293998404404272267", "name": "Signal"},
        "SLACK": {"char": "💻", "id": "4994972469040251302", "name": "Slack"},
        "SKYPE": {"char": "☎️", "id": "4992613535562334989", "name": "Skype"},
        "NETFLIX": {"char": "🎥", "id": "6255738712664050133", "name": "Netflix"},
        "SPOTIFY": {"char": "🎵", "id": "5411392711146095115", "name": "Spotify"},
        "AMAZONPRIME": {"char": "📺", "id": "6111801057061374810", "name": "Amazon Prime"},
        "HOICHOI": {"char": "🍿", "id": "6104822598493801746", "name": "Hoichoi"},
        "DARAZ": {"char": "📦", "id": "5336879280578138635", "name": "Daraz"},
        "FOODPANDA": {"char": "🐼", "id": "5336879280578138635", "name": "Foodpanda"},
        "PATHAO": {"char": "🛵", "id": "5336879280578138635", "name": "Pathao"},
        "ALIEXPRESS": {"char": "🛒", "id": "5336879280578138635", "name": "AliExpress"},
        "SHOPEE": {"char": "🛍️", "id": "5336879280578138635", "name": "Shopee"},
        "PAYONEER": {"char": "💳", "id": "5336879280578138635", "name": "Payoneer"},
        "WISE": {"char": "🦉", "id": "5336879280578138635", "name": "Wise"},
        "CHATGPT": {"char": "🤖", "id": "5296516998996445955", "name": "ChatGPT"},
        "NOTION": {"char": "📓", "id": "5336879280578138635", "name": "Notion"},
        "GITHUB": {"char": "🐙", "id": "5417836094098007862", "name": "GitHub"},
        "CANVA": {"char": "🖌️", "id": "5111661409008092227", "name": "Canva"},
        "FIGMA": {"char": "🎨", "id": "5336879280578138635", "name": "Figma"},
        "UPWORK": {"char": "💼", "id": "5336879280578138635", "name": "Upwork"},
        "FIVERR": {"char": "🟢", "id": "5336879280578138635", "name": "Fiverr"},
        "YAHOO": {"char": "🌐", "id": "5336879280578138635", "name": "Yahoo"},
        "DROPBOX": {"char": "☁️", "id": "5336879280578138635", "name": "Dropbox"},
        "COURSERA": {"char": "📚", "id": "5336879280578138635", "name": "Coursera"},
        "DUOLINGO": {"char": "🗣️", "id": "5336879280578138635", "name": "Duolingo"}
    },
    "status_services": [],
    "custom_messages": DEFAULT_CUSTOM_MESSAGES.copy()
}

FS_KEYS = [
    "agents", "agent_gate_on", "api_default_on_v1",
    "admins", "fw_groups", "otp_link", "withdraw_on", 
    "min_withdraw", "otp_reward", "refer_reward", "ref_commission", "cooldown", 
    "num_req", "num_share", "support_link", "w_methods", "w_group", "stex_keys", "stex_console_only", "sl_keys", "mk_keys", "stex_services",
    "fj_on", "fj_channels", "stex_service_rates", "api_base_url", "api_ranges", "sl_ranges", "child_bots",
    # 🌟 FIX: these were missing before, so every admin edit to premium flags/app icons and
    # custom menu text (start/get_number/refer/withdrawal/support) was silently lost on
    # every restart/redeploy - they are written to the local data file.
    "premium_flags", "premium_apps", "custom_messages", "status_services", "weekly_reset_at", "rate_global", "nexor_keys", "nexor_rate", "ivas_key", "ivas_rate", "api_groups", "range_groups", "guard_data", "auto_backup_on"
]

number_batches = {}
used_numbers_list = []
stex_assigned_numbers = {} 
api_numbers = {}
api_otp_log = {}
mk_requests = {}      # MK request_id -> {number, key, time, seen[]}
number_agent_price = {}   # digits -> agent range price (given-out numbers)
STEX_BASE_URL = "https://api.2oo9.cloud/MXS47FLFX0U/tness/@public/api"
STEX_CONSOLE_ONLY = os.environ.get("STEX_CONSOLE_ONLY", "0").strip().lower() in ("1", "true", "yes")
STEX_LAST_ERROR = {"time": 0, "rid": "", "msg": ""}

def _stex_note_error(rid, msg):
    STEX_LAST_ERROR.update({"time": time.time(), "rid": str(rid), "msg": str(msg)[:300]})
    print(f"Stex error [{rid}]: {msg}")

def _stex_err_text():
    if not STEX_LAST_ERROR.get("time"):
        return ""
    ago = int(time.time() - STEX_LAST_ERROR["time"])
    return f"\n\n⚠️ <b>Last Stex error</b> ({ago}s ago)\nRange: <code>{html.escape(str(STEX_LAST_ERROR['rid']))}</code>\n<code>{html.escape(str(STEX_LAST_ERROR['msg']))}</code>"

def _is_stex_console_only():
    return bool(bot_settings.get("stex_console_only", False) or STEX_CONSOLE_ONLY)
total_uploaded_stats = 0
total_assigned_stats = 0
processed_otps = set() 
user_banned_cache = {}


# 🌟 sAjaxSource (AJAX/DataTable) এবং Fallback HTML Parser Helper Function
# Track active number sessions to expire them automatically
user_active_sessions = {}
_otp_claim_lock = threading.Lock()

assigned_number_rates = {}
sl_assigned_numbers = set()  # digits whose OTP reward must use the configured SL range price
nexor_assigned = {}   # digits -> {"uid":..., "time":...}
nexor_log = {}        # digits -> {"num","service","country","given","otp"}
ivas_assigned = {}    # digits -> {"uid":..., "time":...}   (IVAS panel numbers given out)
ivas_log = {}         # digits -> {"num","service","country","given","otp"}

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

def global_rate_on():
    return bool(bot_settings.get("rate_global", True))

def get_number_rate(num, default=None):
    """OTP rate saved for this number. Keys may be stored with or without '+',
    so match on digits only (this was why file-number rates were ignored and the
    global OTP REWARD was paid instead)."""
    if default is None:
        default = float(bot_settings.get("otp_reward", 0.0))
    digits = re.sub(r"\D", "", str(num or ""))
    if digits and digits in number_agent_price:
        return float(number_agent_price[digits])
    if digits and digits in nexor_assigned:
        return float(bot_settings.get("nexor_rate", 0.0))
    if digits and digits in ivas_assigned:
        return float(bot_settings.get("ivas_rate", 0.0))
    if digits and digits in sl_assigned_numbers:
        for key in (digits, "+" + digits, str(num)):
            if key in assigned_number_rates:
                return float(assigned_number_rates[key])
    if global_rate_on():
        return float(bot_settings.get("otp_reward", 0.0))
    if not digits:
        return float(default)
    for key in (digits, "+" + digits, str(num)):
        if key in assigned_number_rates:
            return float(assigned_number_rates[key])
    if len(digits) >= 8:
        for k, v in list(assigned_number_rates.items()):
            kd = re.sub(r"\D", "", str(k))
            if len(kd) >= 8 and (kd.endswith(digits[-8:]) or digits.endswith(kd[-8:])):
                return float(v)
    return float(default)

def resolve_manual_service_rate(provider_key, service, rng):
    # 🌟 Manually added Voltx/StexSMS/Zebrasms service+country এর জন্য কাস্টম OTP রেট বের করা
    # provider_key: "stex" | "voltx" | "zebrasms"
    if IS_CHILD or global_rate_on():
        return float(bot_settings.get("otp_reward", 0.0))
    if not service:
        return bot_settings.get("otp_reward", 0.0)
    services_dict = bot_settings.get(f"{provider_key}_services", {}).get(service, {})
    for cnt, ranges in services_dict.items():
        if rng in ranges:
            rate = bot_settings.get(f"{provider_key}_service_rates", {}).get(service, {}).get(cnt)
            if rate is not None:
                return float(rate)
            break
    return bot_settings.get("otp_reward", 0.0)

# All persistent state lives in the portable local database file.
DATA_KEYS = [
    "number_batches", "used_numbers_list", "total_uploaded_stats", "total_assigned_stats",
    "stex_assigned_numbers", "processed_otps", "assigned_number_rates", "sl_assigned_numbers", "api_numbers", "api_otp_log", "mk_requests",
]

def load_db():
    global bot_settings, number_batches, used_numbers_list, total_uploaded_stats, total_assigned_stats, stex_assigned_numbers, processed_otps, assigned_number_rates, sl_assigned_numbers, api_numbers, api_otp_log, mk_requests, nexor_assigned, nexor_log, ivas_assigned, ivas_log
    global number_agent_price, user_active_sessions

    try:
        doc = None
        for attempt in range(3):
            try:
                doc = db.collection('settings').document('bot_config').get()
                break
            except Exception as e:
                if attempt == 2:
                    raise
                time.sleep(2 ** attempt)
        if doc.exists:
            fs_data = doc.to_dict()
            for k, val in fs_data.items():
                if k == "custom_messages":
                    for m_key, m_val in val.items():
                        bot_settings["custom_messages"][m_key] = m_val
                else:
                    bot_settings[k] = val
            for m_key, m_val in DEFAULT_CUSTOM_MESSAGES.items():
                if m_key not in bot_settings["custom_messages"]:
                    bot_settings["custom_messages"][m_key] = m_val
        else:
            db.collection('settings').document('bot_config').set({k: bot_settings[k] for k in FS_KEYS if k in bot_settings})
        print("✅ Config loaded from local file!")
    except Exception as e:
        print(f"❌ Error loading config from local file: {e}")

    try:
        doc = None
        for attempt in range(3):
            try:
                doc = db.collection('settings').document('bot_data').get()
                break
            except Exception as e:
                if attempt == 2:
                    raise
                time.sleep(2 ** attempt)
        data = doc.to_dict() if doc.exists else {}
        number_batches = data.get("number_batches", {})
        used_numbers_list = data.get("used_numbers_list", [])
        total_uploaded_stats = data.get("total_uploaded_stats", 0)
        total_assigned_stats = data.get("total_assigned_stats", 0)
        stex_assigned_numbers = data.get("stex_assigned_numbers", {})
        processed_otps = set(data.get("processed_otps", []))
        assigned_number_rates = data.get("assigned_number_rates", {})
        sl_assigned_numbers = set(data.get("sl_assigned_numbers", []))
        api_numbers = data.get("api_numbers", {})
        api_otp_log = data.get("api_otp_log", {})
        mk_requests = data.get("mk_requests", {})
        nexor_assigned = data.get("nexor_assigned", {})
        nexor_log = data.get("nexor_log", {})
        ivas_assigned = data.get("ivas_assigned", {})
        ivas_log = data.get("ivas_log", {})
        number_agent_price = data.get("number_agent_price", {})
        user_active_sessions = {int(k): v for k, v in data.get("user_active_sessions", {}).items()}
        print("✅ Data loaded from local file!")
    except Exception as e:
        print(f"❌ Error loading data from local file: {e}")

def _sync_fs():
    with _sync_lock:
        try:
            # FS_KEYS নয়, সব settings সেভ হয় যাতে কিছু বাদ না পড়ে
            db.collection('settings').document('bot_config').set(dict(bot_settings))
            data = {
                "number_batches": number_batches, "used_numbers_list": used_numbers_list,
                "total_uploaded_stats": total_uploaded_stats, "total_assigned_stats": total_assigned_stats,
                "stex_assigned_numbers": stex_assigned_numbers,
                "processed_otps": list(processed_otps), "assigned_number_rates": assigned_number_rates,
                "sl_assigned_numbers": list(sl_assigned_numbers),
                "api_numbers": api_numbers, "api_otp_log": api_otp_log,
                "mk_requests": dict(mk_requests),
                "nexor_assigned": nexor_assigned, "nexor_log": nexor_log,
                "ivas_assigned": ivas_assigned, "ivas_log": ivas_log,
                "number_agent_price": dict(number_agent_price),
                "user_active_sessions": dict(user_active_sessions),
            }
            db.collection('settings').document('bot_data').set(data)
        except Exception as e:
            print(f"❌ Error saving to local file: {e}")

_save_evt = threading.Event()

def _save_worker():
    while True:
        _save_evt.wait()
        time.sleep(0.4)          # coalesce bursts into ONE write
        _save_evt.clear()
        _sync_fs()

threading.Thread(target=_save_worker, daemon=True).start()
atexit.register(_sync_fs)

def save_db():
    # Debounced: returns instantly, many calls => a single disk write.
    _save_evt.set()

load_db()

def retry_local_load():
    # Keep the in-memory state aligned if the data file is replaced manually.
    while True:
        time.sleep(60)
        try:
            load_db()
        except Exception as e:
            print(f"Deferred local database reload failed: {e}")

user_states = {}
temp_data = {}
user_cooldowns = {}
pending_withdrawals = {}

# ==========================================
# Telegram API & Helpers
# ==========================================
tg_session = requests.Session() # 🌟 Keep-Alive Connection (Makes bot 10x faster)
tg_session.mount("https://", HTTPAdapter(pool_connections=4, pool_maxsize=96))

def api_call(method, payload=None):
    url = f"{BASE_URL}/{method}"
    # getUpdates uses Telegram long-polling (timeout=50), so the HTTP
    # read timeout must be longer than the Telegram polling timeout.
    request_timeout = (10, 65) if method.startswith("getUpdates") else (10, 20)
    for attempt in range(3):
        try:
            res = tg_session.post(url, json=payload, timeout=request_timeout)
            if res.status_code == 429:
                # Telegram flood limit: wait the time Telegram asks for, do NOT hammer it
                try:
                    _j = res.json()
                except ValueError:
                    _j = {}
                _ra = int((_j.get("parameters") or {}).get("retry_after", 3) or 3)
                if attempt < 2 and _ra <= 15:
                    time.sleep(_ra + 1)
                    continue
                print(f"⏳ Telegram rate limit ({method}): retry after {_ra}s")
                return {"ok": False, "error_code": 429,
                        "description": f"Too Many Requests: retry after {_ra}",
                        "parameters": {"retry_after": _ra}}
            res.raise_for_status()
            result = res.json()
            if result.get("ok"):
                return result
            description = result.get("description", "unknown Telegram API error")
            parameters = result.get("parameters", {})
            retry_after = parameters.get("retry_after")
            if retry_after and attempt < 2:
                time.sleep(min(int(retry_after), 10))
                continue
            print(f"Telegram API rejected {method}: {description}")
            return result
        except (requests.RequestException, ValueError) as e:
            if attempt == 2:
                print(f"Telegram API error ({method}): {e}")
                return {}
            time.sleep(2 ** attempt)

def send_message(chat_id, text, reply_markup=None, parse_mode="HTML"):
    payload = {"chat_id": chat_id, "text": text, "parse_mode": parse_mode, "disable_web_page_preview": True}
    if reply_markup: payload["reply_markup"] = reply_markup
    return _send_with_fallback("sendMessage", payload, text)

def send_photo(chat_id, photo_url_or_file_id, caption="", reply_markup=None, parse_mode="HTML"):
    payload = {"chat_id": chat_id, "photo": photo_url_or_file_id, "caption": caption, "parse_mode": parse_mode}
    if reply_markup: payload["reply_markup"] = reply_markup
    return api_call("sendPhoto", payload)

def edit_message(chat_id, message_id, text, reply_markup=None, parse_mode="HTML"):
    payload = {"chat_id": chat_id, "message_id": message_id, "text": text, "parse_mode": parse_mode, "disable_web_page_preview": True}
    if reply_markup: payload["reply_markup"] = reply_markup
    return _send_with_fallback("editMessageText", payload, text)

def delete_message(chat_id, message_id):
    return api_call("deleteMessage", {"chat_id": chat_id, "message_id": message_id})

def answer_callback(callback_id, text="", show_alert=False):
    api_call("answerCallbackQuery", {"callback_query_id": callback_id, "text": text, "show_alert": show_alert})

def generate_emoji_txt(mode):
    """Builds a .txt export in the exact format the flag/app TXT importer expects
    (see wait_for_flag_txt / wait_for_app_txt handling above)."""
    lines = []
    if mode == "flags":
        for code, data in bot_settings.get("premium_flags", {}).items():
            name = data.get("name", "")
            iso = data.get("iso", "")
            char = data.get("char", "")
            eid = data.get("id", "")
            payload = json.dumps({"emoji": char, "id": eid}, ensure_ascii=False)
            lines.append(f"{name} ({code})({iso}) {payload}")
    else:
        for name_key, data in bot_settings.get("premium_apps", {}).items():
            name = data.get("name", name_key)
            char = data.get("char", "")
            eid = data.get("id", "")
            payload = json.dumps({"emoji": char, "id": eid}, ensure_ascii=False)
            lines.append(f"{name} {payload}")
    if not lines:
        return None
    return "\n".join(lines)

def send_document(chat_id, filename, text_content):
    url = f"{BASE_URL}/sendDocument"
    files = {'document': (filename, text_content)}
    data = {'chat_id': chat_id}
    try:
        requests.post(url, data=data, files=files, timeout=(10, 30))
    except requests.RequestException as e:
        print(f"Telegram document upload error: {e}")

# In-memory cache of known user IDs, loaded once from the local database.
all_known_users = set()

def sync_users_list():
    global all_known_users
    try:
        for doc in db.collection('users').select([]).stream():
            all_known_users.add(doc.id)
    except: pass

threading.Thread(target=sync_users_list, daemon=True).start()

def register_user_local(uid):
    all_known_users.add(str(uid))

def broadcast_copymessage(from_chat_id, msg_id):
    success = 0
    failed = 0
    users = [u for u in list(all_known_users) if not is_agent_user(u)]
    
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

_PROTECTED_BLOCKS = re.compile(
    r'(<tg-emoji.*?</tg-emoji>|<code>.*?</code>|<pre>.*?</pre>|<a\s[^>]*>.*?</a>)',
    re.S
)

def render_body_text(text):
    if not text: return str(text)
    # 🌟 FIX: <code>/<pre>/<a> এর ভেতরে <tg-emoji> নেস্ট করা যায় না (Telegram Premium
    # ইউজারের কাছে মেসেজ reject হয়)। তাই এই ব্লকগুলো অপরিবর্তিত রাখা হয়।
    parts = _PROTECTED_BLOCKS.split(str(text))
    for i in range(len(parts)):
        p = parts[i]
        if p.startswith(('<tg-emoji', '<code>', '<pre>', '<a ')):
            continue
        for normal_emj, prem_id in GLOBAL_BODY_EMOJIS.items():
            if normal_emj in p:
                p = p.replace(normal_emj, f'<tg-emoji emoji-id="{prem_id}">{normal_emj}</tg-emoji>')
        parts[i] = p
    return "".join(parts)

def _strip_tg_emoji(text):
    return re.sub(r"<tg-emoji[^>]*>(.*?)</tg-emoji>", r"\1", str(text), flags=re.S)

def _is_parse_error(res):
    return bool(res) and not res.get("ok") and "parse entities" in str(res.get("description", "")).lower()

def _plain_text(text):
    return html.unescape(re.sub(r"<[^>]+>", "", str(text)))

def _sanitize_markup(mk):
    """Keyboard with only the safe fields: drops premium icons, styles and invalid urls."""
    def clean_btn(b):
        if not isinstance(b, dict):
            return b
        nb = {k: v for k, v in b.items() if k not in ("icon_custom_emoji_id", "style")}
        u = nb.get("url")
        if u is not None and not str(u).startswith(("http://", "https://", "tg://")):
            return None
        return nb
    out = {}
    for key, rows in mk.items():
        if key in ("inline_keyboard", "keyboard") and isinstance(rows, list):
            new_rows = []
            for row in rows:
                nr = [cb for cb in (clean_btn(b) for b in row) if cb is not None]
                if nr:
                    new_rows.append(nr)
            out[key] = new_rows
        else:
            out[key] = rows
    return out

def _send_with_fallback(method, payload, text):
    """1) normal  2) without premium <tg-emoji>  3) plain text, no parse_mode.
    Every failure is printed, so the real Telegram error is visible in the console."""
    res = api_call(method, payload)
    if res and res.get("ok"):
        return res
    desc = str((res or {}).get("description", "")).lower()
    # permanent / harmless errors: do not retry
    if any(x in desc for x in ("too many requests", "bot was blocked", "user is deactivated", "chat not found",
                               "message is not modified", "message to edit not found",
                               "message can't be edited")):
        return res
    p2 = dict(payload); p2["text"] = _strip_tg_emoji(text)
    res = api_call(method, p2)
    if res and res.get("ok"):
        print(f"⚠️ {method}: sent only after removing premium emoji (first error: {desc})")
        return res
    p3 = dict(payload); p3["text"] = _plain_text(text); p3.pop("parse_mode", None)
    res = api_call(method, p3)
    if res and res.get("ok"):
        print(f"⚠️ {method}: sent only as plain text (first error: {desc})")
        return res
    # 4) keyboard cleaned (no premium icons / styles / bad urls), 5) no keyboard at all
    mk = payload.get("reply_markup")
    if isinstance(mk, dict):
        p4 = dict(p3); p4["reply_markup"] = _sanitize_markup(mk)
        res = api_call(method, p4)
        if res and res.get("ok"):
            print(f"⚠️ {method}: sent with a simplified keyboard (first error: {desc})")
            return res
        p5 = dict(p3); p5.pop("reply_markup", None)
        res = api_call(method, p5)
        if res and res.get("ok"):
            print(f"⚠️ {method}: sent WITHOUT keyboard (first error: {desc})")
            return res
    print(f"❌ {method} failed completely: {res}")
    return res

def extract_premium_html(msg):
    text = msg.get("text", msg.get("caption", ""))
    entities = msg.get("entities", msg.get("caption_entities", []))
    if not entities: return text
    try:
        b_text = text.encode('utf-16-le')
        c_entities = [e for e in entities if e.get("type") == "custom_emoji"]
        c_entities.sort(key=lambda x: x["offset"], reverse=True)
        for ent in c_entities:
            offset = ent["offset"] * 2
            length = ent["length"] * 2
            eid = ent["custom_emoji_id"]
            emoji_char = b_text[offset:offset+length].decode('utf-16-le')
            html_tag = f'<tg-emoji emoji-id="{eid}">{emoji_char}</tg-emoji>'
            replacement = html_tag.encode('utf-16-le')
            b_text = b_text[:offset] + replacement + b_text[offset+length:]
        return b_text.decode('utf-16-le')
    except Exception as e:
        return text 

def country_code_from_label(country):
    """Return the ISO code from BD, Bangladesh, or Bangladesh (BD)."""
    value = str(country or "").strip().upper()
    match = re.search(r"\(([A-Z]{2})\)\s*$", value)
    if match:
        return match.group(1)
    if value in COUNTRY_META:
        return value
    for iso, (name, _) in COUNTRY_META.items():
        if value == name.upper():
            return iso
    for flag_data in bot_settings.get("premium_flags", {}).values():
        if value == str(flag_data.get("name", "")).strip().upper():
            return str(flag_data.get("iso", "")).upper()
    return ""

def country_display_name(country):
    """Store/display countries consistently as Full Name (ISO).

    Also supports a trailing number to create a 2nd/3rd entry for the same
    country, e.g. "MG 2" -> "Madagascar 2 (MG)", "MG 3" -> "Madagascar 3 (MG)".
    This is used identically by every panel (StexSMS/Voltx/Zebrasms/Yesms).
    """
    raw = str(country or "").strip()
    suffix = ""
    m = re.match(r"^(.*\S)\s+(\d+)$", raw)
    base = raw
    if m and country_code_from_label(m.group(1)):
        base = m.group(1)
        suffix = f" {m.group(2)}"
    iso = country_code_from_label(base)
    # Use the admin's premium flag database for every ISO code, not only the
    # small built-in metadata list.
    for flag_data in bot_settings.get("premium_flags", {}).values():
        if flag_data.get("iso", "").upper() == iso:
            return f"{flag_data.get('name', base)}{suffix} ({iso})"
    if not iso:
        return raw
    return f"{COUNTRY_META.get(iso, (base.title(), ''))[0]}{suffix} ({iso})"

def country_calling_code(country):
    iso = country_code_from_label(country)
    for calling_code, flag_data in bot_settings.get("premium_flags", {}).items():
        if flag_data.get("iso", "").upper() == iso and str(calling_code).isdigit():
            return str(calling_code)
    return COUNTRY_META.get(iso, ("", ""))[1]

def unicode_flag(iso):
    iso = str(iso or "").upper()
    if len(iso) != 2 or not iso.isalpha():
        return "🌍"
    return "".join(chr(127397 + ord(c)) for c in iso)

def get_country_flag_info(country):
    """Resolve a country flag by exact ISO/name matching only."""
    raw = str(country or "").strip()
    iso = country_code_from_label(raw)
    for flag_data in bot_settings.get("premium_flags", {}).values():
        flag_iso = flag_data.get("iso", "").upper()
        flag_name = str(flag_data.get("name", "")).strip().upper()
        if (iso and flag_iso == iso) or (not iso and raw.upper() == flag_name):
            return flag_data.get("char", unicode_flag(flag_iso)), flag_data.get("id")
    return (unicode_flag(iso) if iso else "🌍"), None

def get_flag_info_from_num(num):
    clean = re.sub(r"[^\d]", "", str(num or ""))
    sorted_codes = sorted(bot_settings.get("premium_flags", {}).keys(), key=len, reverse=True)
    for code in sorted_codes:
        if clean.startswith(code):
            data = bot_settings["premium_flags"][code]
            return data["char"], data.get("iso", "XX"), data.get("id")
    # Fallback for countries that do not have a custom Telegram emoji entry.
    for iso, (_, calling) in COUNTRY_META.items():
        if calling and clean.startswith(calling):
            return unicode_flag(iso), iso, None
    return "🌍", "XX", None

def get_flag_and_code(num):
    char, iso, _ = get_flag_info_from_num(num)
    return char, iso

def get_flag_info_html(num_or_iso, return_full_name=False):
    iso_hint = country_code_from_label(num_or_iso)
    if iso_hint:
        num_or_iso = iso_hint
    if len(str(num_or_iso)) == 2:
        for code, data in bot_settings.get("premium_flags", {}).items():
            if data.get("iso", "").upper() == str(num_or_iso).upper():
                eid = data.get("id")
                char = data.get("char")
                name = data.get("name", num_or_iso)
                if return_full_name: return name
                if eid: return f'<tg-emoji emoji-id="{eid}">{char}</tg-emoji>'
                return char
        if str(num_or_iso).upper() in COUNTRY_META:
            iso = str(num_or_iso).upper()
            if return_full_name:
                return COUNTRY_META[iso][0]
            return unicode_flag(iso)
        if return_full_name: return num_or_iso
        return "🌍"
        
    char, detected_iso, eid = get_flag_info_from_num(num_or_iso)
    if return_full_name:
        for code, data in bot_settings.get("premium_flags", {}).items():
            clean = re.sub(r"[^\d]", "", str(num_or_iso))
            if clean.startswith(code): return data.get("name", num_or_iso)
        if detected_iso in COUNTRY_META:
            return COUNTRY_META[detected_iso][0]
        return num_or_iso
        
    if eid:
        return f'<tg-emoji emoji-id="{eid}">{char}</tg-emoji>'
    return char

def mask_number(num):
    clean = num.replace("+", "").replace(" ", "")
    if len(clean) > 6: return f"{clean[:3]}TGZ{clean[-3:]}"
    elif len(clean) > 2: return f"{clean[:1]}TGZ{clean[-1:]}"
    return clean

LANG_MAP = {
    "#EN": "English", "#BN": "Bengali", "#AR": "Arabic", "#HI": "Hindi", 
    "#PA": "Punjabi", "#GU": "Gujarati", "#OR": "Odia", "#TA": "Tamil", 
    "#TE": "Telugu", "#KN": "Kannada", "#ML": "Malayalam", "#SI": "Sinhala", 
    "#TH": "Thai", "#LO": "Lao", "#BO": "Tibetan", "#MY": "Burmese", 
    "#AM": "Amharic", "#KM": "Khmer", "#KA": "Georgian", "#HY": "Armenian", 
    "#HE": "Hebrew", "#EL": "Greek", "#RU": "Russian", "#ZH": "Chinese", 
    "#JA": "Japanese", "#KO": "Korean", "#ID": "Indonesian", "#MS": "Malay", 
    "#VN": "Vietnamese", "#TL": "Filipino", "#ES": "Spanish", "#PT": "Portuguese", 
    "#FR": "French", "#DE": "German", "#IT": "Italian", "#PL": "Polish", 
    "#TR": "Turkish", "#NL": "Dutch", "#SV": "Swedish", "#DA": "Danish", 
    "#NO": "Norwegian", "#FI": "Finnish", "#CS": "Czech", "#SK": "Slovak", 
    "#HU": "Hungarian", "#RO": "Romanian", "#HR": "Croatian", "#BG": "Bulgarian", 
    "#UK": "Ukrainian", "#SW": "Swahili", "#AF": "Afrikaans"
}

# ==========================================
# 🌟 ADVANCED SERVICE & LANGUAGE DETECTION
# ==========================================

SERVICE_SMS_KEYWORDS = {
    # 🟢 Social Media & Chat (Added Arabic Keywords)
    "whatsapp": ["whatsapp", "whatsa", "whatsap", "whats", "whatsapp business", "whatsapp me", "whatsapp code", "whatsap", "واتساب", "واتساپ", "واٹس ایپ", "व्हाट्सएप", "वाट्सएप", "वॉट्सऐप", "व्हाट्सप्प", "হোয়াটসঅ্যাপ", "হোটসঅ্যাপ", "ватсап", "уотсап", "вотсап", "ватс апп", "వాట్సాప్", "വാട്‌സ്ആപ്പ്", "வாட்ஸ்அப்", "ವಾಟ್ಸಾಪ್", "વોટ્સએપ", "ਵਟਸਐਪ", "ହ୍ଵାଟସ୍ ଆପ୍", "වට්ස්ඇප්", "วอตส์แอปป์", "วอทส์แอพ", "ဝက်စ်အက်ပ်", "វ៉តសាប់", "ວອດແອັບ", "ワッツアップ", "왓츠앱", "whatsapp的", "whatsapp验证码", "וואטסאפ", "γουάτσαπ", "ዋትስአፕ", "ვოთსאფი", "վոթսափ"],
    "facebook": ["facebook", "fb", "meta", "fbook", "fb code", "facebook code", "فيسبوك", "فيس بوك"],
    "instagram": ["instagram", "insta", "ig", "ig code", "instagram code", "انستغرام", "انستقرام"],
    "telegram": ["telegram", "tg", "tele", "telegram code", "tg code", "t.me", "تيليجرام", "تليجرام"],
    "tiktok": ["tiktok", "tik tok", "tikvideo", "tiktok code", "tik code", "تيك توك"],
    "snapchat": ["snapchat", "snap", "snap code", "سناب شات"],
    "twitter": ["twitter", "x.com", "x code", "twitter code", "تويتر"],
    "discord": ["discord", "discord code", "ديسكورد"],
    "viber": ["viber", "viber code", "فايبر"],
    "line": ["line", "line code", "line verification", "لاين"],
    "wechat": ["wechat", "we chat", "wechat code", "وي تشات"],
    "signal": ["signal", "signal code", "سيجنال"],
    "linkedin": ["linkedin", "linked in", "لينكد إن"],
    "imo": ["imo", "imo code", "imo verification", "ايمو"],
    "kakaotalk": ["kakao", "kakaotalk", "كاكاو"],
    "qq": ["qq", "tencent qq"],
    "vk": ["vk", "vkontakte"],

    # 🔵 Tech & Mail
    "google": ["google", "gmail", "youtube", "g-", "google voice", "جوجل", "غوغل"],
    "microsoft": ["microsoft", "ms", "outlook", "live.com", "hotmail"],
    "apple": ["apple", "icloud", "itunes", "apple id"],
    "yahoo": ["yahoo", "yahoo code", "ymail"],
    "protonmail": ["proton", "protonmail"],
    
    # 💰 Crypto & Trading
    "binance": ["binance", "bnb", "binances"],
    "coinbase": ["coinbase"],
    "okx": ["okx", "okex"],
    "kucoin": ["kucoin"],
    "bybit": ["bybit"],
    "huobi": ["huobi", "htx"],
    "mexc": ["mexc"],
    "trustwallet": ["trust wallet", "trustwallet"],

    # 💳 Finance & Wallets
    "bkash": ["bkash", "b-kash", "bkash code"],
    "nagad": ["nagad", "nagad code"],
    "rocket": ["rocket", "dutch bangla"],
    "upay": ["upay", "upay code"],
    "paypal": ["paypal", "pay pal"],
    "paytm": ["paytm"],
    "cashapp": ["cash app", "cashapp"],
    "wise": ["wise", "transferwise"],

    # 🛒 E-commerce & Delivery
    "amazon": ["amazon", "amzn", "amazon code"],
    "ebay": ["ebay"],
    "aliexpress": ["aliexpress", "ali express"],
    "alibaba": ["alibaba"],
    "daraz": ["daraz", "daraz code"],
    "foodpanda": ["foodpanda", "food panda"],
    "uber": ["uber", "uber code", "uber verification", "uber eats"],
    "pathao": ["pathao", "pathao ride"],

    # 🎮 Gaming & Entertainment
    "netflix": ["netflix", "netflix code"],
    "spotify": ["spotify", "spotify code"],
    "steam": ["steam", "steam guard"],
    "epicgames": ["epic games", "epicgames"],
    "roblox": ["roblox", "roblox code"],
    "riotgames": ["riot", "riot games", "valorant", "league of legends"],
    "garena": ["garena", "free fire", "freefire"],
    "playstation": ["playstation", "psn"],

    # 🎲 Betting & Casino
    "1xbet": ["1xbet", "1x bet"],
    "melbet": ["melbet", "melbet code"],
    "linebet": ["linebet"],
    "bet365": ["bet365"],
    "megapari": ["megapari"],

    # ❤️ Dating
    "tinder": ["tinder", "tinder code"],
    "bumble": ["bumble"],
    "badoo": ["badoo"]
}

def detect_service(text):
    text_lower = str(text).lower()
    for service_key, keywords in SERVICE_SMS_KEYWORDS.items():
        for kw in keywords:
            if kw in text_lower:
                return service_key.upper()
    return None

def get_service_info_html(service_text, msg_text=""):
    s = str(service_text).upper().strip()
    m = str(msg_text).lower().strip()
    apps = bot_settings.get("premium_apps", {})
    
    detected_service = s
    if m:
        for service_key, keywords in SERVICE_SMS_KEYWORDS.items():
            for kw in keywords:
                if kw in m:
                    detected_service = service_key.upper()
                    break
            if detected_service != s: break

    clean_s = re.sub(r'[^\w\s]', '', detected_service).strip()
    
    for app_name, data in apps.items():
        if app_name == detected_service or app_name == clean_s or app_name in detected_service or detected_service in app_name:
            full_name = data.get("name", app_name.title())
            char = data.get("char", "📱")
            eid = data.get("id")
            if eid: return full_name, f'<tg-emoji emoji-id="{eid}">{char}</tg-emoji>'
            return full_name, char
            
    if len(detected_service) > 20:
        return "Message", "💬"
        
    return detected_service.title(), "📱"

def detect_language(text):
    if not text: return "#EN"
    text_str = str(text)

    # ১. Unicode Block দিয়ে নিখুঁত বর্ণমালা শনাক্তকরণ (100% Accurate for scripts)
    if any('\u0600' <= c <= '\u06ff' for c in text_str): return "#AR" # Arabic / Persian / Urdu
    if any('\u0980' <= c <= '\u09ff' for c in text_str): return "#BN" # Bengali
    if any('\u0900' <= c <= '\u097f' for c in text_str): return "#HI" # Hindi / Marathi / Nepali
    if any('\u0a00' <= c <= '\u0a7f' for c in text_str): return "#PA" # Punjabi (Gurmukhi)
    if any('\u0a80' <= c <= '\u0aff' for c in text_str): return "#GU" # Gujarati
    if any('\u0b00' <= c <= '\u0b7f' for c in text_str): return "#OR" # Odia
    if any('\u0b80' <= c <= '\u0bff' for c in text_str): return "#TA" # Tamil
    if any('\u0c00' <= c <= '\u0c7f' for c in text_str): return "#TE" # Telugu
    if any('\u0c80' <= c <= '\u0cff' for c in text_str): return "#KN" # Kannada
    if any('\u0d00' <= c <= '\u0d7f' for c in text_str): return "#ML" # Malayalam
    if any('\u0d80' <= c <= '\u0dff' for c in text_str): return "#SI" # Sinhala
    if any('\u0e00' <= c <= '\u0e7f' for c in text_str): return "#TH" # Thai
    if any('\u0e80' <= c <= '\u0eff' for c in text_str): return "#LO" # Lao
    if any('\u0f00' <= c <= '\u0fff' for c in text_str): return "#BO" # Tibetan
    if any('\u1000' <= c <= '\u109f' for c in text_str): return "#MY" # Burmese (Myanmar)
    if any('\u1200' <= c <= '\u137f' for c in text_str): return "#AM" # Amharic (Ethiopic)
    if any('\u1780' <= c <= '\u17ff' for c in text_str): return "#KM" # Khmer
    if any('\u10a0' <= c <= '\u10ff' for c in text_str): return "#KA" # Georgian
    if any('\u0530' <= c <= '\u058f' for c in text_str): return "#HY" # Armenian
    if any('\u0590' <= c <= '\u05ff' for c in text_str): return "#HE" # Hebrew
    if any('\u0370' <= c <= '\u03ff' for c in text_str): return "#EL" # Greek
    if any('\u0400' <= c <= '\u04ff' for c in text_str): return "#RU" # Russian / Ukrainian (Cyrillic)
    if any('\u4e00' <= c <= '\u9fff' for c in text_str): return "#ZH" # Chinese
    if any('\u3040' <= c <= '\u309f' or '\u30a0' <= c <= '\u30ff' for c in text_str): return "#JA" # Japanese
    if any('\uac00' <= c <= '\ud7af' for c in text_str): return "#KO" # Korean

    # ২. OTP Keyword দিয়ে ভাষা শনাক্তকরণ (Latin script languages)
    text_lower = text_str.lower()
    
    # Asian / Pacific
    if any(w in text_lower for w in ["kode verifikasi", "jangan bagikan", "rahasia"]): return "#ID" # Indonesian
    if any(w in text_lower for w in ["kod pengesahan", "jangan kongsi"]): return "#MS" # Malay
    if any(w in text_lower for w in ["mã của bạn", "không chia sẻ", "mã xác minh"]): return "#VN" # Vietnamese
    if any(w in text_lower for w in ["ang iyong code", "huwag ibahagi"]): return "#TL" # Tagalog / Filipino
    
    # European / Americas
    if any(w in text_lower for w in ["código", "tu código", "verificación", "no compartas"]): return "#ES" # Spanish
    if any(w in text_lower for w in ["seu código", "código de verificação", "não compartilhe"]): return "#PT" # Portuguese
    if any(w in text_lower for w in ["code secret", "ne partagez pas", "votre code"]): return "#FR" # French
    if any(w in text_lower for w in ["dein code", "bestätigungscode", "nicht teilen"]): return "#DE" # German
    if any(w in text_lower for w in ["il tuo codice", "codice di verifica", "non condividere"]): return "#IT" # Italian
    if any(w in text_lower for w in ["twój kod", "nie udostępniaj", "kod weryfikacyjny"]): return "#PL" # Polish
    if any(w in text_lower for w in ["doğrulama kodu", "paylaşmayın", "onay kodu"]): return "#TR" # Turkish
    if any(w in text_lower for w in ["jouw code", "verificatiecode", "niet delen"]): return "#NL" # Dutch
    if any(w in text_lower for w in ["din kod", "verifieringskod", "dela inte"]): return "#SV" # Swedish
    if any(w in text_lower for w in ["bekræftelseskode", "del ikke"]): return "#DA" # Danish
    if any(w in text_lower for w in ["bekreftelseskode", "ikke del"]): return "#NO" # Norwegian
    if any(w in text_lower for w in ["vahvistuskoodi", "älä jaa"]): return "#FI" # Finnish
    if any(w in text_lower for w in ["váš kód", "ověřovací kód", "nesdílejte"]): return "#CS" # Czech
    if any(w in text_lower for w in ["overovací kód", "nezdieľajte"]): return "#SK" # Slovak
    if any(w in text_lower for w in ["ellenőrző kód", "ne oszd meg"]): return "#HU" # Hungarian
    if any(w in text_lower for w in ["codul tău", "codul de verificare", "nu partaja"]): return "#RO" # Romanian
    if any(w in text_lower for w in ["kontrolni kod", "kod za potvrdu", "ne delite"]): return "#HR" # Croatian/Serbian
    if any(w in text_lower for w in ["код за потвърждение", "не споделяйте"]): return "#BG" # Bulgarian
    if any(w in text_lower for w in ["ваш код", "код підтвердження"]): return "#UK" # Ukrainian
    
    # African
    if any(w in text_lower for w in ["msimbo wako", "usishiriki"]): return "#SW" # Swahili
    if any(w in text_lower for w in ["verifikasiekode", "moenie deel nie"]): return "#AF" # Afrikaans
    
    # ৩. উপরের কোনোটি না মিললে ডিফল্ট
    return "#EN"

def parse_chat_id(text):
    text = text.strip()
    if text.startswith("-100") or (text.startswith("-") and text[1:].isdigit()):
        return text
    if "t.me/" in text:
        parts = text.split("/")
        username = parts[-1]
        if username: return "@" + username if not username.startswith("@") else username
    if text.startswith("@"):
        return text
    return "@" + text

def is_admin(user_id):
    return user_id in bot_settings["admins"] or user_id == OWNER_ID

def _orig_check_force_join(user_id):
    if not bot_settings["fj_on"] or not bot_settings["fj_channels"]: return True
    if is_admin(user_id): return True
    for ch in bot_settings["fj_channels"]:
        res = api_call("getChatMember", {"chat_id": ch, "user_id": user_id})
        if res.get("ok") and res["result"]["status"] not in ["left", "kicked"]: continue
        desc = str(res.get("description", "")).lower()
        if any(x in desc for x in ("chat not found", "bot is not a member", "not enough rights",
                                   "member list is inaccessible", "chat_admin_required", "channel_private")):
            # the channel itself is misconfigured (bot not admin / wrong id): do not lock everybody out
            print(f"⚠️ Force-join channel {ch} cannot be checked, skipped: {desc}")
            continue
        return False
    return True

_fj_link_cache = {}

def _fj_join_url(ch):
    ch = str(ch).strip()
    if ch in _fj_link_cache:
        return _fj_link_cache[ch]
    url = ""
    if ch.startswith("@"):
        url = "https://t.me/" + ch[1:]
    elif ch.startswith(("http://", "https://", "tg://")):
        url = ch
    elif re.fullmatch(r"-?\d+", ch):
        try:
            info = api_call("getChat", {"chat_id": int(ch)}).get("result") or {}
            if info.get("username"):
                url = "https://t.me/" + info["username"]
            else:
                url = info.get("invite_link") or ""
                if not url:
                    url = api_call("exportChatInviteLink", {"chat_id": int(ch)}).get("result") or ""
        except Exception:
            url = ""
    elif re.fullmatch(r"[A-Za-z0-9_]{4,}", ch):
        url = "https://t.me/" + ch
    if url:
        _fj_link_cache[ch] = url
    return url

def _orig_send_force_join_msg(chat_id):
    kb = []
    for ch in bot_settings["fj_channels"]:
        url = _fj_join_url(ch)
        if not url:
            continue
        kb.append([{"text": f"Join Channel", "icon_custom_emoji_id": "5789428375261023681", "url": url, "style": "primary"}])
    kb.append([{"text": "Check Joined", "icon_custom_emoji_id": "5352694861990501856", "callback_data": "check_fj", "style": "success"}])
    send_message(chat_id, render_body_text(f"{PEM['warn']} <b>Please join our channels to use the bot!</b>"), reply_markup={"inline_keyboard": kb})

def is_user_banned(user_id):
    if is_admin(user_id): return False
    if user_id in user_banned_cache and time.time() - user_banned_cache[user_id]['time'] < 60:
        return user_banned_cache[user_id]['banned']
    banned = False
    if db:
        try:
            doc = db.collection('users').document(str(user_id)).get()
            banned = doc.exists and doc.to_dict().get("banned", False)
        except: pass
    user_banned_cache[user_id] = {'banned': banned, 'time': time.time()}
    return banned

# ==========================================
# Captcha Auto Login & Parsing Core
# ==========================================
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

# 🌟 Advanced Automated Background Captcha Solver 🌟
# ==========================================
# Local User Management
# ==========================================
user_cache = {}

def default_user(user_id):
    return {
        "user_id": user_id,
        "balance": 0.0,
        "total_refers": 0,
        "total_otps": 0,
        "banned": False,
        "verified": False,
        "display_name": "User",
        "api_enabled": True,       # API is ON by default for every user
    }

def _uid_key(user_id):
    return str(user_id).strip()

def _uid_int(user_id):
    s = _uid_key(user_id)
    if s and (s.isdigit() or (s.startswith("-") and s[1:].isdigit())):
        try:
            return int(s)
        except Exception:
            pass
    return user_id

def get_user(user_id):
    uid_key = _uid_key(user_id)
    fallback = default_user(_uid_int(uid_key))
    doc_ref = db.collection('users').document(uid_key)
    try:
        with _local_db_lock:
            raw = local_db_store.get('users', {}).get(uid_key)
            if isinstance(raw, dict):
                data = {**fallback, **raw}
                cached = user_cache.get(uid_key)
                if isinstance(cached, dict):
                    cached.clear()
                    cached.update(data)
                    return cached
                user_cache[uid_key] = data
                return data
            doc_ref.set(fallback)
    except Exception as e:
        print(f"Local user read/write deferred for {uid_key}: {e}")
    cached = user_cache.get(uid_key)
    if isinstance(cached, dict):
        return cached
    user_cache[uid_key] = fallback
    return fallback

_counter_lock = threading.Lock()

def bd_today():
    # "Today" resets at 12:00 AM Bangladesh time (UTC+6)
    return (datetime.utcnow() + timedelta(hours=6)).strftime("%Y-%m-%d")

def bump_otp_counters(uid):
    """+1 to total / weekly / today OTP counters (today resets itself daily)."""
    uid_key = _uid_key(uid)
    today = bd_today()
    try:
        with _counter_lock:
            with _local_db_lock:
                u = get_user(uid_key)
                ref = db.collection('users').document(uid_key)
                patch = {
                    "user_id": _uid_int(uid_key),
                    "total_otps": local_ops.Increment(1),
                    "weekly_otps": local_ops.Increment(1),
                    "today_otps": local_ops.Increment(1),
                }
                if u.get("today_date") != today:
                    ref.set({"user_id": _uid_int(uid_key), "today_date": today, "today_otps": 0}, merge=True)
                ref.set(patch, merge=True)
                saved = local_db_store.get('users', {}).get(uid_key, {})
                u.update(saved)
                user_cache[uid_key] = u
    except Exception as e:
        print(f"OTP counter error for {uid_key}: {e}")

def sync_user_display_name(chat_id, msg):
    # 🌟 Keeps each user's display name up to date (used by the public Leader Board).
    # Only writes when the name actually changes.
    try:
        uid_key = _uid_key(chat_id)
        frm = msg.get("from", {})
        full_name = f"{frm.get('first_name', '').strip()} {frm.get('last_name', '').strip()}".strip() or "User"
        u_data = get_user(uid_key)
        if u_data.get("display_name") != full_name:
            u_data["display_name"] = full_name
            user_cache[uid_key] = u_data
            try: db.collection('users').document(uid_key).set({"display_name": full_name}, merge=True)
            except Exception as e: print(f"Display name save error for {uid_key}: {e}")
    except Exception as e:
        print(f"Display name sync error for {chat_id}: {e}")

def update_balance(user_id, amount):
    uid_key = _uid_key(user_id)
    try:
        amt = float(amount)
        with _counter_lock:
            with _local_db_lock:
                user = get_user(uid_key)
                doc_ref = db.collection('users').document(uid_key)
                current = float(local_db_store.get('users', {}).get(uid_key, {}).get("balance", user.get("balance", 0.0)) or 0.0)
                new_bal = round(current + amt, 6)
                doc_ref.set({"user_id": _uid_int(uid_key), "balance": new_bal}, merge=True)
                user["balance"] = new_bal
                user_cache[uid_key] = user
    except Exception as e:
        print(f"Balance update error for {uid_key} ({amount}): {e}")


# ---- long callback_data guard (Telegram max 64 bytes) ----
_cb_short = {}
def _cbd(data):
    if len(data.encode("utf-8")) <= 64:
        return data
    token = "nxs_" + uuid.uuid4().hex[:12]
    _cb_short[token] = data
    return token

def _nx_split(rest):
    """'SERVICE_Country (CC)' -> (service, country); works even if names contain '_'."""
    for s, cnts in bot_settings.get("stex_services", {}).items():
        if rest.startswith(s + "_"):
            c = rest[len(s) + 1:]
            if c in cnts:
                return s, c
    parts = rest.split("_", 1)
    return parts[0], (parts[1] if len(parts) > 1 else "")

# ---- Refer commission: referrer earns per OTP of the referred user ----
def _get_referrer(uid):
    u = get_user(uid)
    ref = u.get("referred_by")
    if ref is None:
        try:
            d = db.collection('users').document(str(uid)).get()
            if d.exists:
                ref = (d.to_dict() or {}).get("referred_by")
                if ref is not None:
                    u["referred_by"] = ref
        except Exception:
            pass
    return ref

def _pay_referral_commission_now(owner_id):
    try:
        rate = float(cfg_for(owner_id, "ref_commission") or 0)
        if rate <= 0:
            return
        inviter = _get_referrer(owner_id)
        if not inviter:
            return
        inviter = int(inviter)
        if inviter == int(owner_id):
            return
        update_balance(inviter, rate)
        try:
            db.collection('users').document(str(inviter)).update({"ref_commission_earned": local_ops.Increment(rate)})
        except Exception:
            pass
        save_db()
        send_message(inviter, render_body_text(
            f"{PEM['gift']} <b>Referral Commission!</b>\n"
            f"------------------\n"
            f"🔥 <b>You Received {rate} TK</b>\n"
            f"------------------\n"
            f"{PEM['user']} <b>From User ID:</b> <code>{owner_id}</code>"))
    except Exception as e:
        print(f"Referral commission error: {e}")

def pay_referral_commission(owner_id):
    threading.Thread(target=_pay_referral_commission_now, args=(owner_id,), daemon=True).start()

def add_referral(inviter_id, new_user_id):
    if not get_user(new_user_id).get("ref_paid", False):
        get_user(new_user_id) 
        reward = cfg_for(inviter_id, "refer_reward")
        update_balance(inviter_id, reward)
        inv_key = _uid_key(inviter_id)
        with _local_db_lock:
            db.collection('users').document(inv_key).set({"user_id": _uid_int(inv_key), "total_refers": local_ops.Increment(1)}, merge=True)
            inv_u = get_user(inv_key)
        get_user(new_user_id)["ref_paid"] = True
        db.collection('users').document(_uid_key(new_user_id)).set({"ref_paid": True}, merge=True)
        
        # আপনার দেওয়া নতুন ডিজাইন
        ref_msg = (
            f"{PEM['gift']} <b>New Referral !</b>\n"
            f"------------------\n"
            f"🔥 <b>You Received {reward} TK</b>\n"
            f"------------------\n"
            f"{PEM['user']} <b>From User ID:</b> <code>{new_user_id}</code>"
        )
        send_message(inviter_id, render_body_text(ref_msg))

# ==========================================
# UI Keyboards & Menu Builders
# ==========================================
def get_cancel_kb():
    return {"inline_keyboard": [[{"text": "Cancel", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "cancel_state", "style": "danger"}]]}

# ==========================================
# AGENT SYSTEM
# Agent = Code + User ID. Agent-এর নিজের API / TGZ / Range price / Force Join / Payment / Groups
# ==========================================
_agent_ctx = threading.local()

def _agents():
    return bot_settings.setdefault("agents", {})

def _agent_key(name):
    return re.sub(r"\s+", " ", str(name or "")).strip().lower()

def agent_codes_of(uid):
    return [a for a in _agents().values() if str(a.get("uid")) == str(uid)]

def is_agent(uid):
    return bool(agent_codes_of(uid))

def agent_owner_ids():
    return {str(a.get("uid")) for a in _agents().values()}

def agent_owner_key(uid):
    for k, a in _agents().items():
        if str(a.get("uid")) == str(uid):
            return k
    return None

def _agent_of_user(uid):
    if uid is None or is_admin(uid):
        return None
    key = _agent_key_of_user(uid)
    return _agents().get(key) if key else None

def agent_logged_in(uid):
    if is_admin(uid) or not bot_settings.get("agent_gate_on", True) or not _agents():
        return True
    if agent_owner_key(uid):
        return True
    key = get_user(uid).get("agent_key")
    return bool(key) and key in _agents()

def agent_try_login(uid, code):
    key = _agent_key(code)
    if not key or key not in _agents():
        return False
    get_user(uid)["agent_key"] = key
    try:
        db.collection("users").document(str(uid)).set({"agent_key": key}, merge=True)
    except Exception as e:
        print(f"Agent login save error for {uid}: {e}")
    return True

def agent_gate(uid, text):
    if agent_logged_in(uid):
        return False
    if agent_try_login(uid, text):
        send_message(uid, render_body_text(f"{PEM['ok']} <b>Agent login সফল!</b>"), reply_markup=main_menu(uid))
    else:
        send_message(uid, render_body_text(f"{PEM['lock']} <b>Agent Code দিন</b>\nবট ব্যবহার করতে সঠিক Agent Code লিখুন।"))
    return True

def _agent_key_of_user(uid):
    if is_admin(uid):
        return None
    own = agent_owner_key(uid)
    if own:
        return own
    k = get_user(uid).get("agent_key")
    return k if k in _agents() else None

def _wd_agent_key(uid):
    return None if is_agent(uid) else _agent_key_of_user(uid)

def _wd_target(uid):
    if is_agent(uid):
        return bot_settings.get("w_group") or OWNER_ID
    k = _agent_key_of_user(uid)
    if k and k in _agents():
        return _agents()[k].get("uid")
    return cfg_for(uid, "w_group") or None

def _can_process_withdraw(uid, data):
    if is_admin(uid):
        return True
    req = _get_withdraw(data[5:].partition("|")[0])
    if not req or not req.get("agent") or str(req.get("user_id")) == str(uid):
        return False
    a = _agents().get(req["agent"])
    return bool(a) and str(a.get("uid")) == str(uid)

# ---- Withdraw History (pending requests are approved / rejected right here) ----
WD_PENDING_PER_VIEW = 10
_wd_lock = threading.Lock()

def _get_withdraw(req_id):
    with _local_db_lock:
        rec = local_db_store.get("withdrawals", {}).get(req_id)
    if rec is None:
        rec = pending_withdrawals.get(req_id)
    return dict(rec) if rec else None

def _claim_withdraw(req_id, new_status):
    """Marks a PENDING request once. Returns the record, or None if already processed."""
    with _wd_lock:
        rec = _get_withdraw(req_id)
        if not rec or str(rec.get("status", "pending")).lower() != "pending":
            return None
        db.collection('withdrawals').document(req_id).set(dict(rec, status=new_status), merge=True)
        rec.update(pending_withdrawals.pop(req_id, {}))
        return rec

def withdraw_history_view(akey=None):
    """akey=None -> admin (all requests), otherwise only that agent's users."""
    with _local_db_lock:
        items = [(i, dict(d)) for i, d in local_db_store.get("withdrawals", {}).items()
                 if akey is None or d.get("agent") == akey]
    items.sort(key=lambda x: str(x[1].get("timestamp", "")))
    esc = lambda x: html.escape(str(x))
    status = lambda d: str(d.get("status", "pending")).lower()
    pending = [x for x in items if status(x[1]) == "pending"]
    done = [x for x in items if status(x[1]) != "pending"][::-1]
    paid = sum(float(d.get("amount", 0) or 0) for _, d in done if status(d) in ("approved", "success", "paid"))
    sep = "━━━━━━━━━━━━━━━"
    lines, kb = [], []
    if pending:
        lines.append(f"⏳ Pending: <b>{len(pending)}</b> (নিচের মেসেজগুলোতে)")
    if pending and done:
        lines.append(sep)
    for rid, d in done[:10]:
        icon = "❌" if status(d) == "rejected" else "✅"
        when = str(d.get("timestamp", ""))[:16].replace("T", " ")
        lines.append(f"{icon} <b>{d.get('amount', 0)}৳</b> | {esc(d.get('method', ''))} | "
                     f"<code>{esc(d.get('number') or 'N/A')}</code>\n"
                     f"user <code>{esc(d.get('user_id', ''))}</code> | {esc(when)}")
    body = "\n".join(lines) or "<i>কোনো history নেই</i>"
    text = f"📜 <b>WITHDRAW HISTORY</b>\n{sep}\nPaid total: <b>{paid}৳</b>\n{sep}\n{body}\n{sep}"
    kb.append([_acb("Refresh", "lb_w_history" if akey is None else f"ac:scr:wdh:{akey}", "primary")])
    kb.append([_acb("Back", "lb_main" if akey is None else f"ac:scr:main:{akey}", "danger")])
    return render_body_text(text), {"inline_keyboard": kb}

_wd_cards = {}   # chat_id -> message ids of the request cards currently shown there

def _withdraw_card(req_id, d):
    uid = d.get("user_id", "")
    name = html.escape(str(d.get("full_name") or uid))
    text = (f"🎙 <b>NEW WITHDRAWAL REQUEST</b>\n\n👤 <b>USER:</b> <a href='tg://user?id={uid}'>{name}</a>\n"
            f"💳 <b>WITHDRAWAL:</b> {d.get('amount', 0)} TK\n🍏 <b>NUMBER:</b> <code>{html.escape(str(d.get('number') or 'N/A'))}</code>\n"
            f"🏦 <b>METHOD:</b> {html.escape(str(d.get('method', '')))}\n\n🧾 <b>REQ ID:</b> {req_id}\n👨‍⚖️ <b>PROCESSED BY ADMIN</b>")
    kb = {"inline_keyboard": [[{"text": "APPROVE", "icon_custom_emoji_id": "5352694861990501856", "callback_data": f"wapp_{req_id}", "style": "success"},
                               {"text": "REJECT", "icon_custom_emoji_id": "5420130255174145507", "callback_data": f"wrej_{req_id}", "style": "danger"}]]}
    return render_body_text(text), kb

def show_withdraw_history(chat_id, msg_id, akey=None):
    """History panel + one card per pending request."""
    text, kb = withdraw_history_view(akey)
    edit_message(chat_id, msg_id, text, reply_markup=kb)
    for mid in _wd_cards.pop(chat_id, []):      # Refresh must not leave duplicate cards
        delete_message(chat_id, mid)
    with _local_db_lock:
        pending = [(i, dict(d)) for i, d in local_db_store.get("withdrawals", {}).items()
                   if str(d.get("status", "pending")).lower() == "pending" and (akey is None or d.get("agent") == akey)]
    pending.sort(key=lambda x: str(x[1].get("timestamp", "")))
    for rid, d in pending[:WD_PENDING_PER_VIEW]:
        card, card_kb = _withdraw_card(rid, d)
        res = send_message(chat_id, card, reply_markup=card_kb)
        if res and res.get("ok"):
            _wd_cards.setdefault(chat_id, []).append(res["result"]["message_id"])

def cfg_for(uid, name):
    a = _agent_of_user(uid)
    if a and name in a.get("cfg", {}):
        return a["cfg"][name]
    return bot_settings.get(name)

def _eff(cfg, name):
    return cfg[name] if name in cfg else bot_settings.get(name)

def _keys_now(prov):
    uid = getattr(_agent_ctx, "uid", None)
    if uid is not None:
        a = _agent_of_user(uid)
        ks = [str(k).strip().strip("'\"") for k in (a.get("cfg", {}).get("api_keys", {}).get(prov, []) if a else []) if str(k).strip().strip("'\"")]
        if ks:
            return ks
    return [str(k).strip().strip("'\"") for k in bot_settings.get(f"{prov}_keys", []) if str(k).strip().strip("'\"")]

def fetch_for(uid, rid):
    _agent_ctx.uid = uid
    try:
        return fetch_number(rid)
    finally:
        _agent_ctx.uid = None

def _all_keys(prov):
    out = list(bot_settings.get(f"{prov}_keys", []))
    for a in _agents().values():
        for k in a.get("cfg", {}).get("api_keys", {}).get(prov, []):
            if k not in out:
                out.append(k)
    return out

def agent_price_for(uid, text):
    a = _agent_of_user(uid)
    if not a:
        return None
    t = str(text or "").strip().replace("+", "").upper()
    best, blen = None, -1
    for k, v in a.get("cfg", {}).get("range_prices", {}).items():
        ck = str(_clean_rid(k)).upper()
        if ck and t.startswith(ck) and len(ck) > blen:
            best, blen = float(v), len(ck)
    return best

def agent_price_for_country(uid, service, country):
    if not _agent_of_user(uid):
        return None
    cands = list(bot_settings.get("stex_services", {}).get(service, {}).get(country, []))
    for b in number_batches.values():
        if b.get("service") == service and b.get("country") == country:
            cands += [n.get("num", "") for n in b.get("numbers", [])[:5]]
    for c in cands:
        p = agent_price_for(uid, c)
        if p is not None:
            return p
    return None

def agent_mark_number(uid, num, hint=""):
    p = agent_price_for(uid, num)
    if p is None and hint:
        p = agent_price_for(uid, hint)
    if p is None:
        a = _agent_of_user(uid)
        if a and "otp_reward" in a.get("cfg", {}):
            p = float(a["cfg"]["otp_reward"])
    if p is not None:
        d = re.sub(r"\D", "", str(num or ""))
        if d:
            number_agent_price[d] = p
    return p

def fj_for(uid):
    a = _agent_of_user(uid)
    cfg = a.get("cfg", {}) if a else {}
    if a and "fj_on" in cfg:
        return bool(cfg["fj_on"]), list(cfg.get("fj_channels", []))
    return bool(bot_settings.get("fj_on")), list(bot_settings.get("fj_channels", []))

def check_force_join(user_id):
    on, channels = fj_for(user_id)
    if not on or not channels or is_admin(user_id):
        return True
    for ch in channels:
        res = api_call("getChatMember", {"chat_id": ch, "user_id": user_id})
        if res.get("ok") and res["result"]["status"] not in ["left", "kicked"]:
            continue
        desc = str(res.get("description", "")).lower()
        if any(x in desc for x in ("chat not found", "bot is not a member", "not enough rights",
                                   "member list is inaccessible", "chat_admin_required", "channel_private")):
            print(f"⚠️ Force-join channel {ch} cannot be checked, skipped: {desc}")
            continue
        return False
    return True

def send_force_join_msg(chat_id):
    _, channels = fj_for(chat_id)
    kb = []
    for ch in channels:
        url = _fj_join_url(ch)
        if url:
            kb.append([{"text": "Join Channel", "icon_custom_emoji_id": "5789428375261023681", "url": url, "style": "primary"}])
    kb.append([{"text": "Check Joined", "icon_custom_emoji_id": "5352694861990501856", "callback_data": "check_fj", "style": "success"}])
    send_message(chat_id, render_body_text(f"{PEM['warn']} <b>Please join our channels to use the bot!</b>"),
                 reply_markup={"inline_keyboard": kb})

def _normalize_tg_channel_url(raw):
    s = str(raw or "").strip()
    if not s:
        return ""
    if s.startswith("@"):
        handle = s[1:].strip().split("/")[0].split("?")[0]
        return f"https://t.me/{handle}" if handle else ""
    low = s.lower()
    if low.startswith("http://"):
        s = "https://" + s[7:]
        low = s.lower()
    if low.startswith("t.me/") or low.startswith("telegram.me/"):
        s = "https://" + s
        low = s.lower()
    if low.startswith("https://t.me/") or low.startswith("https://telegram.me/"):
        return s
    if re.fullmatch(r"[A-Za-z0-9_]{4,64}", s):
        return f"https://t.me/{s}"
    return ""

AC_FIELD_SCREEN = {
    "api_mk": "api", "api_stex": "api",
    "minw": "tgz", "otp_r": "tgz", "ref_r": "tgz", "ref_comm": "tgz", "cool": "tgz",
    "num_req": "tgz", "num_share": "tgz", "support": "tgz", "otp": "tgz", "wgroup": "tgz",
    "wm": "pay", "range_key": "rng", "range_price": "rng", "fj_add": "fj",
    "api_sl": "api", "api_nexor": "api", "fw_add": "grp", "rg_add": "grp",
    "news_ch": "main",
}
AC_NUM_FIELDS = {
    "minw": ("min_withdraw", "float"), "otp_r": ("otp_reward", "float"), "ref_r": ("refer_reward", "float"),
    "ref_comm": ("ref_commission", "float"), "cool": ("cooldown", "int"),
    "num_req": ("num_req", "int"), "num_share": ("num_share", "int"),
}
AC_PROMPTS = {
    "api_mk": "📝 MK API Key লিখুন:",
    "api_stex": "📝 Stex API Key লিখুন:",
    "api_sl": "📝 SL API Key লিখুন:",
    "fw_add": "📝 OTP Group এর ID লিখুন (-100... বা @username):",
    "rg_add": "📝 Range Group এর ID লিখুন (-100... বা @username):",
    "api_nexor": "📝 Nexor API Key লিখুন:",
    "minw": "📝 Min Withdraw লিখুন (যেমন 30):",
    "otp_r": "📝 OTP Reward লিখুন (যেমন 0.5)। এটা শুধু আপনার users-এর OTP-তে লাগবে:",
    "ref_r": "📝 Refer Reward লিখুন (যেমন 0.2):",
    "ref_comm": "📝 Ref Commission লিখুন (যেমন 0.1):",
    "cool": "📝 Cooldown লিখুন সেকেন্ডে (যেমন 10):",
    "num_req": "📝 NUM/REQ লিখুন (যেমন 3):",
    "num_share": "📝 NUM/SHARE লিখুন (যেমন 1):",
    "support": "📝 Support Link লিখুন (https://t.me/...):",
    "otp": "📝 OTP Group Link লিখুন:",
    "wgroup": "📝 Withdrawal Group ID লিখুন (-100... বা @username):",
    "wm": "📝 নতুন Payment Method এর নাম লিখুন (যেমন bKash):",
    "range_key": "📝 Range লিখুন (যেমন 251922, RC-23276345, SLVN-ITA-1):",
    "range_price": "💰 এই range এর OTP Price লিখুন (যেমন 0.5):",
    "fj_add": "📝 Channel Username বা ID লিখুন (যেমন @channel বা -100...):",
    "news_ch": "📢 আপনার Tools News Channel লিংক লিখুন (যেমন https://t.me/... বা @username):",
}

def _acb(label, data, style="primary"):
    return {"text": label, "callback_data": _cbd(data), "style": style}

def ac_cancel_kb(screen, akey):
    return {"inline_keyboard": [[{"text": "Cancel", "callback_data": _cbd(f"ac:scr:{screen}:{akey}"), "style": "danger"}]]}

def ac_allowed(uid, akey):
    if is_admin(uid):
        return akey in _agents()
    return _agents().get(akey, {}).get("uid") == uid

def actl_render(screen, akey, uid):
    a = _agents().get(akey)
    back_target = "agent_main" if is_admin(uid) else "close_msg"
    if not a:
        return render_body_text("❌ Agent পাওয়া যায়নি।"), {"inline_keyboard": [[_acb("Back", back_target, "danger")]]}
    cfg = a.setdefault("cfg", {})
    api = cfg.get("api_keys", {})
    mk, st = api.get("mk", []), api.get("stex", [])
    ready = "✅ Ready" if (mk or st) else "⚠️ API নেই"
    sep = "━━━━━━━━━━━━━━━"
    name = html.escape(str(a.get("name", "")))

    if screen == "api":
        adm = is_admin(uid)
        PROVS = [("mk", "MK"), ("stex", "Stex"), ("sl", "SL"), ("nexor", "Nexor")]
        lines = "\n".join(f"{lbl} Keys: <b>{len(api.get(p, []))}</b>" for p, lbl in PROVS)
        note = ("<i>Admin এই Agent-এর API set করে দেয়।</i>" if not adm else "<i>Admin: এখানে এই Agent-এর API যোগ/মুছুন।</i>")
        text = f"🔌 <b>API SETUP</b>\n{sep}\n{lines}\n{sep}\n{note}"
        kb = []
        if adm:
            for p, lbl in PROVS:
                kb.append([_acb(f"Add {lbl} API", f"ac:in:api_{p}:{akey}", "success")])
        for p, lbl in PROVS:
            for i, k in enumerate(api.get(p, [])):
                if adm:
                    kb.append([_acb(f"❌ {lbl} #{i+1}: {str(k)[:8]}...", f"ac:del:{p}:{i}:{akey}", "danger")])
                else:
                    kb.append([_acb(f"✅ {lbl} #{i+1}: {str(k)[:8]}...", f"ac:scr:api:{akey}", "success")])
        kb.append([_acb("Back", f"ac:scr:main:{akey}", "danger")])

    elif screen == "tgz":
        w = "ON ✅" if _eff(cfg, "withdraw_on") else "OFF ❌"
        text = (f"🕹 <b>TGZ CONTROL (Agent)</b>\n{sep}\n"
                f"WITHDRAW: <b>{w}</b>\n"
                f"MIN WITHDRAW: <b>{_eff(cfg, 'min_withdraw')}</b>\n"
                f"OTP REWARD: <b>{_eff(cfg, 'otp_reward')}</b>\n"
                f"REFER REWARD: <b>{_eff(cfg, 'refer_reward')}</b>\n"
                f"REF COMMISSION: <b>{_eff(cfg, 'ref_commission')}</b>\n"
                f"COOLDOWN: <b>{_eff(cfg, 'cooldown')}s</b>\n"
                f"NUM/REQ: <b>{_eff(cfg, 'num_req')}</b>  NUM/SHARE: <b>{_eff(cfg, 'num_share')}</b>\n"
                f"SUPPORT: <code>{html.escape(str(_eff(cfg, 'support_link') or '-'))}</code>\n"
                f"OTP GROUP: <code>{html.escape(str(_eff(cfg, 'otp_link') or '-'))}</code>\n"
                f"PAYMENT: {html.escape(', '.join(_eff(cfg, 'w_methods') or []) or '-')}\n{sep}\n"
                f"<i>যা set করেননি, সেটা admin-এর value ব্যবহার করবে।</i>")
        kb = [[_acb(f"WITHDRAW: {w}", f"ac:tog:withdraw:{akey}")],
              [_acb(f"MIN WITHDRAW: {_eff(cfg, 'min_withdraw')}", f"ac:in:minw:{akey}"),
               _acb(f"OTP REWARD: {_eff(cfg, 'otp_reward')}", f"ac:in:otp_r:{akey}")],
              [_acb(f"REFER REWARD: {_eff(cfg, 'refer_reward')}", f"ac:in:ref_r:{akey}"),
               _acb(f"REF COMMISSION: {_eff(cfg, 'ref_commission')}", f"ac:in:ref_comm:{akey}")],
              [_acb(f"COOLDOWN: {_eff(cfg, 'cooldown')}s", f"ac:in:cool:{akey}"),
               _acb(f"NUM/REQ: {_eff(cfg, 'num_req')}", f"ac:in:num_req:{akey}")],
              [_acb(f"NUM/SHARE: {_eff(cfg, 'num_share')}", f"ac:in:num_share:{akey}")],
              [_acb("SUPPORT LINK", f"ac:in:support:{akey}"), _acb("OTP GROUP", f"ac:in:otp:{akey}")],
              [_acb("W. METHODS", f"ac:scr:pay:{akey}")],
              [_acb("Back", f"ac:scr:main:{akey}", "danger")]]

    elif screen == "pay":
        methods = _eff(cfg, "w_methods") or []
        body = "\n".join(f"• {html.escape(str(m))}" for m in methods) or "<i>কোনো method নেই</i>"
        text = f"💳 <b>PAYMENT METHODS</b>\n{sep}\n{body}\n{sep}"
        kb = [[_acb(f"❌ {m}", f"ac:del:wm:{i}:{akey}", "danger")] for i, m in enumerate(methods)]
        kb.append([_acb("Add Method", f"ac:in:wm:{akey}", "success")])
        kb.append([_acb("Back", f"ac:scr:tgz:{akey}", "danger")])

    elif screen == "rng":
        rp = cfg.get("range_prices", {})
        body = "\n".join(f"• <code>{html.escape(k)}</code> → <b>{v}</b> TK" for k, v in rp.items()) or "<i>কোনো custom range নেই</i>"
        text = (f"💰 <b>RANGE PRICE</b>\n{sep}\n{body}\n{sep}\n"
                f"<i>এই range বাদে বাকি সব price admin-এর সেট করা।</i>")
        kb = [[_acb(f"❌ {k}", f"ac:del:rng:{i}:{akey}", "danger")] for i, k in enumerate(rp)]
        kb.append([_acb("Add Range", f"ac:in:range_key:{akey}", "success")])
        kb.append([_acb("Back", f"ac:scr:main:{akey}", "danger")])

    elif screen == "fj":
        on = "ON ✅" if _eff(cfg, "fj_on") else "OFF ❌"
        chans = cfg.get("fj_channels", []) if "fj_channels" in cfg else list(bot_settings.get("fj_channels", []))
        body = "\n".join(f"• {html.escape(str(c))}" for c in chans) or "<i>কোনো channel নেই</i>"
        text = f"🔗 <b>FORCE JOIN (Agent)</b>\n{sep}\nStatus: <b>{on}</b>\n{body}\n{sep}"
        kb = [[_acb(f"Force Join: {on}", f"ac:tog:fj:{akey}")]]
        kb += [[_acb(f"❌ {c}", f"ac:del:fj:{i}:{akey}", "danger")] for i, c in enumerate(cfg.get("fj_channels", []))]
        kb.append([_acb("Add Channel", f"ac:in:fj_add:{akey}", "success")])
        kb.append([_acb("Back", f"ac:scr:main:{akey}", "danger")])

    elif screen == "grp":
        fwl = cfg.get("fw_groups", [])
        rgl = cfg.get("range_groups", [])
        text = (f"📣 <b>OTP GROUPS (Agent)</b>\n{sep}\n"
                f"OTP Groups: <b>{len(fwl)}</b>\nRange Groups: <b>{len(rgl)}</b>\n{sep}\n"
                f"<i>এখানে যোগ করা group-এ শুধু এই Agent-এর users-এর OTP যাবে।</i>")
        kb = [[_acb("Add OTP Group", f"ac:in:fw_add:{akey}", "success")]]
        kb += [[_acb(f"❌ OTP Group: {g.get('chat_id')}", f"ac:del:fwg:{i}:{akey}", "danger")] for i, g in enumerate(fwl)]
        kb.append([_acb("Add Range Group", f"ac:in:rg_add:{akey}", "success")])
        kb += [[_acb(f"❌ Range Group: {g.get('chat_id')}", f"ac:del:rgg:{i}:{akey}", "danger")] for i, g in enumerate(rgl)]
        kb.append([_acb("Back", f"ac:scr:main:{akey}", "danger")])

    elif screen == "usr":
        text = (f"👥 <b>MY USERS</b>\n{sep}\n"
                f"Users: <b>{len(agent_user_ids(akey))}</b>\n{sep}\n"
                f"<i>শুধু এই Agent-এর users-এর উপর কাজ করবে।</i>")
        kb = [[_acb("Manage Balance", f"ac:u:bal:{akey}", "primary"), _acb("Ban / Unban", f"ac:u:ban:{akey}", "danger")],
              [_acb("User Profile", f"ac:u:prof:{akey}", "success"), _acb("User List", f"ac:scr:ulist:{akey}", "primary")],
              [_acb("Back", f"ac:scr:main:{akey}", "danger")]]

    elif screen == "ulist":
        lines, total = agent_users_text(akey)
        body = "\n".join(lines) or "<i>কোনো user নেই</i>"
        text = f"📋 <b>MY USER LIST</b> ({total})\n{sep}\n{body}\n{sep}"
        kb = [[_acb("Back", f"ac:scr:usr:{akey}", "danger")]]

    elif screen == "wdh":
        return withdraw_history_view(akey)

    else:
        news_ch = _normalize_tg_channel_url(cfg.get("news_channel", ""))
        news_ch_disp = html.escape(news_ch) if news_ch else "<i>সেট করা নেই</i>"
        text = (f"{PEM['crown']} <b>AGENT CONTROL</b>\n{sep}\n"
                f"🔑 Code: <code>{name}</code>\n"
                f"👤 User ID: <code>{a.get('uid')}</code>\n"
                f"📊 Status: <b>{ready}</b>\n"
                f"📢 News Channel: {news_ch_disp}\n{sep}")
        kb = [[_acb("API (Providers)", f"ac:scr:api:{akey}")],
              [_acb("TGZ Control", f"ac:scr:tgz:{akey}")],
              [_acb("Range Price", f"ac:scr:rng:{akey}")],
              [_acb("Force Join", f"ac:scr:fj:{akey}")],
              [_acb("📢 Edit News Channel" if news_ch else "📢 Add News Channel", f"ac:in:news_ch:{akey}", "primary")]
              + ([_acb("❌ Remove", f"ac:del:news_ch:0:{akey}", "danger")] if news_ch else []),
              [_acb("Withdraw History", f"ac:scr:wdh:{akey}", "success")],
              [_acb("OTP Groups", f"ac:scr:grp:{akey}", "success"), _acb("Users", f"ac:scr:usr:{akey}", "success")],
              [_acb("Broadcast (my users)", f"ac:bc:{akey}", "primary")]]
        if is_admin(uid):
            kb.append([_acb("Agent List", "agent_main", "success")])
        else:
            kb.append([_acb("Close", "close_msg", "danger")])

    return render_body_text(text), {"inline_keyboard": kb}

def agent_admin_text():
    gate = "ON ✅" if bot_settings.get("agent_gate_on", True) else "OFF ❌"
    return render_body_text(
        f"{PEM['crown']} <b>AGENT MANAGEMENT</b>\n━━━━━━━━━━━━━━━\n"
        f"🔐 Login Gate: <b>{gate}</b>\n"
        f"🔑 Total Agents: <b>{len(_agents())}</b>\n━━━━━━━━━━━━━━━\n"
        f"<i>Agent Code → User ID → Setup</i>")

def agent_admin_keyboard():
    kb = []
    for key, a in _agents().items():
        kb.append([
            {"text": f"⚙️ {a.get('name', key)} ({a.get('uid')})", "callback_data": _cbd(f"ac:scr:main:{key}"), "style": "primary"},
            {"text": "❌", "callback_data": _cbd(f"agent_del_{key}"), "style": "danger"},
        ])
    kb.append([{"text": "Add Agent", "icon_custom_emoji_id": "5420323438508155202", "callback_data": "agent_add", "style": "success"}])
    gate = "ON" if bot_settings.get("agent_gate_on", True) else "OFF"
    kb.append([{"text": f"Login Gate: {gate}", "icon_custom_emoji_id": "5352694861990501856", "callback_data": "agent_gate", "style": "primary"}])
    kb.append([{"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "back_to_admin", "style": "danger"}])
    return {"inline_keyboard": kb}

def agent_cancel_kb():
    return {"inline_keyboard": [[{"text": "Cancel", "icon_custom_emoji_id": "5267490665117275176",
                                  "callback_data": "agent_main", "style": "danger"}]]}

def agent_apply_input(akey, field, value, t):
    a = _agents().get(akey)
    if a is None:
        return False, "Agent পাওয়া যায়নি।"
    cfg = a.setdefault("cfg", {})
    if field.startswith("api_"):
        prov = field[4:]
        lst = cfg.setdefault("api_keys", {}).setdefault(prov, [])
        added_any = False
        for line in str(value or "").splitlines():
            k = line.strip().strip("'\"")
            if k and k not in lst:
                lst.append(k)
                added_any = True
        if not lst and not added_any:
            return False, "সঠিক API Key লিখুন।"
    elif field in AC_NUM_FIELDS:
        key, kind = AC_NUM_FIELDS[field]
        try:
            v = int(value) if kind == "int" else float(value)
            if v < 0:
                raise ValueError
        except ValueError:
            return False, "সঠিক number দিন (০ বা বেশি)।"
        cfg[key] = v
    elif field == "news_ch":
        norm = _normalize_tg_channel_url(value)
        if not norm:
            return False, "সঠিক Telegram Channel লিংক দিন (https://t.me/... বা @username)।"
        cfg["news_channel"] = norm
    elif field == "support":
        cfg["support_link"] = value
    elif field == "otp":
        cfg["otp_link"] = value
    elif field == "wgroup":
        cfg["w_group"] = parse_chat_id(value)
    elif field == "wm":
        cfg.setdefault("w_methods", list(bot_settings.get("w_methods", []))).append(value)
    elif field == "fw_add":
        cfg.setdefault("fw_groups", []).append({"chat_id": parse_chat_id(value), "buttons": []})
    elif field == "rg_add":
        cfg.setdefault("range_groups", []).append({"chat_id": parse_chat_id(value), "show_country": False})
    elif field == "fj_add":
        cfg["fj_on"] = True
        cfg.setdefault("fj_channels", []).append(parse_chat_id(value))
    elif field == "range_key":
        rk = re.sub(r"\s+", "", str(value or ""))
        if not re.fullmatch(r"[A-Za-z0-9_\-:.+]{1,64}", rk):
            return False, "সঠিক range লিখুন (যেমন 251922 বা RC-23276345)।"
        cleaned_rk = _clean_rid(rk)
        if not cleaned_rk:
            return False, "সঠিক range লিখুন (যেমন 251922 বা RC-23276345)।"
        t["rkey"] = cleaned_rk
        return "NEXT", AC_PROMPTS["range_price"]
    elif field == "range_price":
        try:
            price = float(value)
            if price < 0:
                raise ValueError
        except ValueError:
            return False, "সঠিক price দিন (০ বা বেশি)।"
        cfg.setdefault("range_prices", {})[t["rkey"]] = price
    else:
        return False, "অজানা field।"
    save_db()
    return True, ""

def actl_handle_callback(call, chat_id, msg_id, data):
    parts = data.split(":")
    if len(parts) < 3:
        return False
    act = parts[1]

    if act == "scr":
        _, _, screen, akey = data.split(":", 3)
        if not ac_allowed(chat_id, akey):
            answer_callback(call["id"], "🚫 এটা আপনার Agent না।", show_alert=True)
            return True
        if screen == "wdh":
            show_withdraw_history(chat_id, msg_id, akey)
            return True
        text, kb = actl_render(screen, akey, chat_id)
        edit_message(chat_id, msg_id, text, reply_markup=kb)
        return True

    if act == "in":
        _, _, field, akey = data.split(":", 3)
        if not ac_allowed(chat_id, akey) or field not in AC_FIELD_SCREEN or (field.startswith("api_") and not is_admin(chat_id)):
            answer_callback(call["id"], "🚫 Not allowed", show_alert=True)
            return True
        user_states[chat_id] = "wait_actl"
        temp_data[chat_id] = {"msg_id": msg_id, "field": field, "akey": akey}
        edit_message(chat_id, msg_id, render_body_text(AC_PROMPTS[field]),
                     reply_markup=ac_cancel_kb(AC_FIELD_SCREEN[field], akey))
        return True

    if act == "u":
        _, _, mode, akey = data.split(":", 3)
        if not ac_allowed(chat_id, akey):
            answer_callback(call["id"], "🚫 Not allowed", show_alert=True)
            return True
        user_states[chat_id] = "wait_actl_user"
        temp_data[chat_id] = {"msg_id": msg_id, "mode": mode, "akey": akey}
        prompt = {"bal": "💰 এই Agent-এর User ID লিখুন (balance দেবেন):",
                  "ban": "🚫 এই Agent-এর User ID লিখুন (ban/unban হবে):",
                  "prof": "👤 এই Agent-এর User ID লিখুন:"}[mode]
        edit_message(chat_id, msg_id, render_body_text(prompt), reply_markup=ac_cancel_kb("usr", akey))
        return True

    if act == "bc":
        _, _, akey = data.split(":", 2)
        if not ac_allowed(chat_id, akey):
            answer_callback(call["id"], "🚫 Not allowed", show_alert=True)
            return True
        user_states[chat_id] = "wait_actl_bc"
        temp_data[chat_id] = {"msg_id": msg_id, "akey": akey}
        edit_message(chat_id, msg_id, render_body_text("📢 এখন যে মেসেজ পাঠাতে চান সেটা পাঠান।\n<i>শুধু এই Agent-এর users পাবে।</i>"),
                     reply_markup=ac_cancel_kb("main", akey))
        return True

    if act == "tog":
        _, _, what, akey = data.split(":", 3)
        if not ac_allowed(chat_id, akey):
            answer_callback(call["id"], "🚫 Not allowed", show_alert=True)
            return True
        cfg = _agents()[akey].setdefault("cfg", {})
        if what == "withdraw":
            cfg["withdraw_on"] = not _eff(cfg, "withdraw_on")
            screen = "tgz"
        else:
            cfg["fj_on"] = not _eff(cfg, "fj_on")
            screen = "fj"
        save_db()
        text, kb = actl_render(screen, akey, chat_id)
        edit_message(chat_id, msg_id, text, reply_markup=kb)
        return True

    if act == "del":
        _, _, kind, idx, akey = data.split(":", 4)
        if not ac_allowed(chat_id, akey) or (kind in ("mk", "stex", "sl", "nexor") and not is_admin(chat_id)):
            answer_callback(call["id"], "🚫 Not allowed", show_alert=True)
            return True
        cfg = _agents()[akey].setdefault("cfg", {})
        i = int(idx)
        screen = {"mk": "api", "stex": "api", "sl": "api", "nexor": "api", "wm": "pay", "rng": "rng", "fj": "fj", "fwg": "grp", "rgg": "grp", "news_ch": "main"}[kind]
        if kind in ("mk", "stex", "sl", "nexor"):
            lst = cfg.setdefault("api_keys", {}).setdefault(kind, [])
            if 0 <= i < len(lst): lst.pop(i)
        elif kind == "wm":
            lst = cfg.setdefault("w_methods", list(bot_settings.get("w_methods", [])))
            if 0 <= i < len(lst): lst.pop(i)
        elif kind == "fj":
            lst = cfg.setdefault("fj_channels", [])
            if 0 <= i < len(lst): lst.pop(i)
        elif kind == "fwg":
            lst = cfg.setdefault("fw_groups", [])
            if 0 <= i < len(lst): lst.pop(i)
        elif kind == "rgg":
            lst = cfg.setdefault("range_groups", [])
            if 0 <= i < len(lst): lst.pop(i)
        elif kind == "news_ch":
            cfg.pop("news_channel", None)
        elif kind == "rng":
            rp = cfg.setdefault("range_prices", {})
            keys = list(rp)
            if 0 <= i < len(keys): rp.pop(keys[i])
        save_db()
        text, kb = actl_render(screen, akey, chat_id)
        edit_message(chat_id, msg_id, text, reply_markup=kb)
        return True

    return False


def migrate_api_default_on():
    # One-time: every EXISTING user gets API enabled (new users get it from default_user).
    if bot_settings.get("api_default_on_v1"):
        return
    with _local_db_lock:
        for d in local_db_store.get("users", {}).values():
            d["api_enabled"] = True
        _write_local_db()
    user_cache.clear()
    bot_settings["api_default_on_v1"] = True
    save_db()
    print("✅ API enabled for all existing users")

def is_agent_user(uid):
    try:
        return _agent_key_of_user(int(uid)) is not None
    except Exception:
        return False

def _owner_agent_cfg(uid):
    k = _agent_key_of_user(uid) if uid is not None else None
    if not k or k not in _agents():
        return None
    return _agents()[k].setdefault("cfg", {})

def agent_user_ids(akey):
    with _local_db_lock:
        owners = agent_owner_ids()
        return [int(u) for u, d in local_db_store.get("users", {}).items() if d.get("agent_key") == akey and u not in owners]

def _user_of_agent(uid, akey):
    return str(uid) not in agent_owner_ids() and get_user(int(uid)).get("agent_key") == akey

def agent_broadcast(from_chat, msg_id, akey):
    ids = agent_user_ids(akey)
    ok_n = fail = 0
    sess = requests.Session()
    url = f"{BASE_URL}/copyMessage"
    for uid in ids:
        try:
            r = sess.post(url, json={"chat_id": uid, "from_chat_id": from_chat, "message_id": msg_id}, timeout=5).json()
            if r.get("ok"): ok_n += 1
            else: fail += 1
        except Exception:
            fail += 1
        time.sleep(0.035)
    send_message(from_chat, render_body_text(f"📢 <b>Agent Broadcast Completed!</b>\n✅ Success: {ok_n}\n❌ Failed: {fail}\n👥 Total: {len(ids)}"))

def agent_users_text(akey):
    ids = agent_user_ids(akey)
    lines = []
    for uid in ids[:30]:
        d = get_user(uid)
        lines.append(f"👤 <code>{uid}</code> | {html.escape(str(d.get('display_name', 'User')))} | 💰 {d.get('balance', 0)}৳ | 📩 {d.get('total_otps', 0)}")
    return lines, len(ids)

def agent_user_profile_text(uid):
    d = get_user(int(uid))
    return (f"👤 <b>USER PROFILE</b>\n━━━━━━━━━━━━━━━\n🆔 ID: <code>{uid}</code>\n"
            f"💰 Balance: {d.get('balance', 0.0)} ৳\n🤝 Total Refers: {d.get('total_refers', 0)}\n"
            f"🔐 Total OTPs: {d.get('total_otps', 0)}\n🚫 Banned: {d.get('banned', False)}\n"
            f"🔌 API: {'Enabled ✅' if d.get('api_enabled') else 'Disabled 🚫'}\n━━━━━━━━━━━━━━━")

def main_menu(user_id):
    kb = [
        [
            {"text": "GET NUMBER", "icon_custom_emoji_id": "5337132498965010628", "style": "primary"}, 
            {"text": "2FA ONLINE", "icon_custom_emoji_id": "5267421176841398765", "style": "primary"}
        ],
        [
            {"text": "Refer", "icon_custom_emoji_id": "5420396762189831222", "style": "success"}, 
            {"text": "WITHDRAWAL", "icon_custom_emoji_id": "5352585194295564660", "style": "danger"}
        ],
        [
            {"text": "Leader Board", "icon_custom_emoji_id": "5440539497383087970", "style": "success"},
            {"text": "SUPPORT", "icon_custom_emoji_id": "5420145051336485498", "style": "primary"}
        ]
    ]
    # 🌟 FIX: STATUS is now visible to every user, not just admins - it shows a
    # rate card of the configured services, each with its country + OTP rate.
    # Admin Panel stays admin-only.
    kb.append([{"text": "API DOCUMENT", "icon_custom_emoji_id": "5197288647275071607", "style": "primary"}])
    if is_agent(user_id):
        kb.append([{"text": "Agent Control", "icon_custom_emoji_id": "5420155432272438703", "style": "primary"}])
    if is_admin(user_id):
        kb.append([{"text": "STATUS", "icon_custom_emoji_id": "5352877703043258544", "style": "success"}, {"text": "Admin Panel", "icon_custom_emoji_id": "5420155432272438703", "style": "danger"}])
    else:
        kb.append([{"text": "STATUS", "icon_custom_emoji_id": "5352877703043258544", "style": "success"}])
    return {"keyboard": kb, "resize_keyboard": True}

def get_money_stats(last=10):
    """Totals over ALL users + withdrawal totals / latest rows (read straight from the local DB)."""
    with _local_db_lock:
        users = list(local_db_store.get("users", {}).values())
        wds = list(local_db_store.get("withdrawals", {}).items())
    def _f(x):
        try: return float(x or 0)
        except Exception: return 0.0
    st = {
        "otp": sum(int(_f(u.get("total_otps"))) for u in users),
        "balance": sum(_f(u.get("balance")) for u in users),
        "paid": 0.0, "paid_n": 0, "pend": 0.0, "pend_n": 0, "rej": 0.0, "rej_n": 0,
    }
    for _id, w in wds:
        amt, s_ = _f(w.get("amount")), str(w.get("status", "pending")).lower()
        if s_ in ("approved", "success", "paid"):
            st["paid"] += amt; st["paid_n"] += 1
        elif s_ == "rejected":
            st["rej"] += amt; st["rej_n"] += 1
        else:
            st["pend"] += amt; st["pend_n"] += 1
    wds.sort(key=lambda x: str(x[1].get("timestamp", "")), reverse=True)
    st["rows"] = [dict(w, _id=i) for i, w in wds[:last]]
    return st


def _fmt_money(x):
    return f"{x:,.2f}".rstrip("0").rstrip(".") if x else "0"


def get_admin_text():
    users_count = len(all_known_users - agent_owner_ids()) # 🌟 Zero Cost User Count!
    total_files = len(number_batches)
    available_nums = sum(len(b["numbers"]) for b in number_batches.values())
    ms = get_money_stats(0)

    txt = f"""
{PEM['admin']} <b>ADMIN CONTROL PANEL</b> {PEM['admin']}
━━━━━━━━━━━━━━━━━━

{PEM['graph']} <b>DATABASE OVERVIEW</b>
— — — — — — — — — —
{PEM['user']} Users      » {users_count}
{PEM['file']} Files      » {total_files}
{PEM['num']} Numbers    » {total_uploaded_stats}
{PEM['ok']} Assigned   » {total_assigned_stats}
{PEM['rocket']} Available  » {available_nums}

{PEM['graph']} <b>MONEY OVERVIEW</b>
— — — — — — — — — —
{PEM.get('msg', '📩')} Total OTP   » {ms['otp']}
{PEM.get('money', '💰')} Balance     » {_fmt_money(ms['balance'])}৳ <i>(not withdrawn yet)</i>

{PEM['graph']} <b>STOCK LEVEL</b>
— — — — — — — — — —
[██████░░░░░░░░░] {available_nums} free
"""
    return render_body_text(txt)

def _admin_panel_keyboard_full():
    return {"inline_keyboard": [
        [{"text": "Agent", "icon_custom_emoji_id": "5420145051336485498", "callback_data": "agent_main", "style": "success"}],
        [{"text": "LEADER BOARD SYSTEM", "icon_custom_emoji_id": "5353032893096567467", "callback_data": "lb_main", "style": "success"}],
        [{"text": "Withdrawal History", "icon_custom_emoji_id": "5348469219761626211", "callback_data": "lb_w_history", "style": "success"}],
        [{"text": "Upload Number", "icon_custom_emoji_id": "5353001161878182134", "callback_data": "upload_num", "style": "primary"},
         {"text": "Delete files", "icon_custom_emoji_id": "5422557736330106570", "callback_data": "delete_files", "style": "danger"}],
        [{"text": "Backup", "icon_custom_emoji_id": "5352597830089347330", "callback_data": "backup_menu", "style": "success"},
         {"text": "API Users", "icon_custom_emoji_id": "5197288647275071607", "callback_data": "ul_p_0", "style": "primary"}],
        [{"text": "Broadcast", "icon_custom_emoji_id": "5789428375261023681", "callback_data": "broadcast_msg", "style": "success"},
         {"text": "System", "icon_custom_emoji_id": "5420155432272438703", "callback_data": "system_settings", "style": "primary"}],
        [{"text": "Used number", "icon_custom_emoji_id": "5352694861990501856", "callback_data": "show_used", "style": "success"},
         {"text": "Unused number", "icon_custom_emoji_id": "5352597830089347330", "callback_data": "show_unused", "style": "success"}],
        [{"text": "Close", "icon_custom_emoji_id": "5420130255174145507", "callback_data": "close_msg", "style": "danger"}]
    ]}

def _system_settings_keyboard_full():
    return {"inline_keyboard": [
        [{"text": "StexSMS Control", "icon_custom_emoji_id": "5336972142066047577", "callback_data": "stex_control", "style": "success"},
         {"text": "SL Control", "icon_custom_emoji_id": "5336972142066047577", "callback_data": "sl_control", "style": "success"}],
        [{"text": "Nexor Control", "icon_custom_emoji_id": "5336972142066047577", "callback_data": "nxr_main", "style": "success"},
         {"text": "API Group", "icon_custom_emoji_id": "5197288647275071607", "callback_data": "nxr_grp", "style": "primary"}],
        [{"text": "IVAS Control", "icon_custom_emoji_id": "5336972142066047577", "callback_data": "iva_main", "style": "success"},
         {"text": "MK Control", "icon_custom_emoji_id": "5336972142066047577", "callback_data": "mk_control", "style": "success"}],
        [{"text": "Force Join System", "icon_custom_emoji_id": "5420517437885943844", "callback_data": "manage_fj", "style": "primary"},
         {"text": "Admin Management", "icon_custom_emoji_id": "5420145051336485498", "callback_data": "manage_admins", "style": "danger"}],
        [{"text": "OTP Group", "icon_custom_emoji_id": "5190447043545438788", "callback_data": "manage_otp_groups", "style": "danger"},
         {"text": "User Management", "icon_custom_emoji_id": "5193063022226086560", "callback_data": "user_management", "style": "primary"}], 
        [{"text": "TGZ Control", "icon_custom_emoji_id": "5193100774988617665", "callback_data": "TGZ_control", "style": "primary"},
         {"text": "Premium Emoji", "icon_custom_emoji_id": "5352552689983067014", "callback_data": "manage_emojis", "style": "success"}],
        [{"text": "Menu Design", "icon_custom_emoji_id": "5190751148704833975", "callback_data": "menu_design_list", "style": "primary"},
         {"text": "Test", "icon_custom_emoji_id": "5190781475468915802", "callback_data": "test_message_flow", "style": "primary"}], 
        [{"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "back_to_admin", "style": "danger"}]
    ]}

# Buttons a CHILD bot's admin must never see / use
CHILD_BLOCKED_CB = (
    "upload_num", "delete_files", "del_b_", "show_used", "show_unused", "dl_used", "dl_unused",
    "api_rng_", "slr_", "stex_control", "toggle_stex_mode", "test_stex_keys", "sl_control", "add_sl_key", "view_sl_keys", "del_slk_", "mk_control", "add_mk_key", "view_mk_keys", "del_mkk_", "test_mk_key", "add_stex_key", "view_stex_keys", "del_nxa_", "manage_stex_srv",
    "nx_", "nxr_", "manage_emojis", "up_flags_txt", "up_apps_txt", "add_single_emoji", "del_all_flags",
    "dl_flags_txt", "dl_apps_txt", "bots_", "agent_", "ac:",
)

def _filter_child_kb(kb):
    if not IS_CHILD:
        return kb
    rows = []
    for row in kb["inline_keyboard"]:
        row = [b for b in row if not str(b.get("callback_data", "")).startswith(CHILD_BLOCKED_CB)]
        if row:
            rows.append(row)
    return {"inline_keyboard": rows}

def admin_panel_keyboard():
    kb = _admin_panel_keyboard_full()
    return _filter_child_kb(kb)

def system_settings_keyboard():
    return _filter_child_kb(_system_settings_keyboard_full())

def get_user_management_text():
    # 🌟 Fast & Free User Management Stats!
    total = len(all_known_users - agent_owner_ids())
    
    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    txt = f"""➖➖➖➖➖➖➖➖
《 👋 USER VIEW 》
➖➖➖➖➖➖➖➖
📊 LIVE STATISTICS:
➖➖➖➖➖➖➖➖
🫂 TOTAL USERS: {total}
✅ VERIFIED USERS: (Hidden to save DB Cost)
🚫 BANNED USERS: (Hidden to save DB Cost)
➖➖➖➖➖➖➖➖
⌛ UPDATED: {now_str}"""
    return render_body_text(txt)

def user_management_keyboard():
    return {"inline_keyboard": [
        [{"text": "Manage Balance", "icon_custom_emoji_id": "5190576863226933563", "callback_data": "um_manage_balance", "style": "primary"},
         {"text": "Ban/Unban User", "icon_custom_emoji_id": "5334807341109908955", "callback_data": "um_ban_unban", "style": "danger"}],
        [{"text": "User Profile", "icon_custom_emoji_id": "5352861489541714456", "callback_data": "um_user_profile", "style": "success"},
         {"text": "User List / API", "icon_custom_emoji_id": "5197288647275071607", "callback_data": "ul_p_0", "style": "primary"}],
        [{"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "system_settings", "style": "primary"}]
    ]}

def menu_design_list_keyboard():
    return {"inline_keyboard": [
        [{"text": "Edit /start Menu", "icon_custom_emoji_id": "5395444784611480792", "callback_data": "md_edit_start", "style": "primary"}],
        [{"text": "Edit GET NUMBER", "icon_custom_emoji_id": "5337132498965010628", "callback_data": "md_edit_get_number", "style": "success"},
         {"text": "Edit Select Country", "icon_custom_emoji_id": "5336972142066047577", "callback_data": "md_edit_select_country", "style": "primary"}],
        [{"text": "Edit Refer", "icon_custom_emoji_id": "5420396762189831222", "callback_data": "md_edit_refer", "style": "primary"}],
        [{"text": "Edit WITHDRAWAL", "icon_custom_emoji_id": "5352585194295564660", "callback_data": "md_edit_withdrawal", "style": "danger"},
         {"text": "Edit SUPPORT", "icon_custom_emoji_id": "5420145051336485498", "callback_data": "md_edit_support", "style": "danger"}],
        [{"text": "Reset Defaults", "icon_custom_emoji_id": "5192812028632274956", "callback_data": "md_reset_defaults", "style": "success"}],
        [{"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "system_settings", "style": "primary"}]
    ]}

def menu_edit_options_keyboard(menu_key):
    return {"inline_keyboard": [
        [{"text": "Edit Body (Text)", "icon_custom_emoji_id": "5395444784611480792", "callback_data": f"md_text_{menu_key}", "style": "primary"}],
        [{"text": "Edit Inline Buttons", "icon_custom_emoji_id": "5420155432272438703", "callback_data": f"md_btns_{menu_key}", "style": "success"}],
        [{"text": "Back to Menus", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "menu_design_list", "style": "danger"}]
    ]}

def menu_buttons_list_keyboard(menu_key):
    kb = []
    btns = bot_settings["custom_messages"].get(menu_key, {}).get("buttons", [])
    for idx, btn in enumerate(btns):
        kb.append([{"text": f"Del: {btn['text']}", "icon_custom_emoji_id": "5420130255174145507", "callback_data": f"md_delbtn_{menu_key}_{idx}", "style": "danger"}])
    kb.append([{"text": "Add Inline Button", "icon_custom_emoji_id": "5420323438508155202", "callback_data": f"md_addbtn_{menu_key}", "style": "success"}])
    kb.append([{"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": f"md_edit_{menu_key}", "style": "primary"}])
    return {"inline_keyboard": kb}

def emoji_settings_keyboard():
    return {"inline_keyboard": [
        [{"text": "Upload Flags (TXT)", "icon_custom_emoji_id": "5353001161878182134", "callback_data": "up_flags_txt", "style": "primary"},
         {"text": "Download Flags", "icon_custom_emoji_id": "5257969839313526622", "callback_data": "dl_flags_txt", "style": "success"}],
        [{"text": "Upload Services (TXT)", "icon_custom_emoji_id": "5353001161878182134", "callback_data": "up_apps_txt", "style": "primary"},
         {"text": "Download Services", "icon_custom_emoji_id": "5257969839313526622", "callback_data": "dl_apps_txt", "style": "success"}],
        [{"text": "Delete All Flags", "icon_custom_emoji_id": "5422557736330106570", "callback_data": "del_all_flags", "style": "danger"},
         {"text": "Add Single Emoji", "icon_custom_emoji_id": "5420323438508155202", "callback_data": "add_single_emoji", "style": "success"}],
        [{"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "system_settings", "style": "danger"}]
    ]}

def status_services_keyboard():
    kb = []
    for idx, srv in enumerate(bot_settings.get("status_services", [])):
        kb.append([{"text": f"Delete {srv}", "icon_custom_emoji_id": "5420130255174145507", "callback_data": f"status_del_srv_{idx}", "style": "danger"}])
    kb.append([{"text": "Add Service", "icon_custom_emoji_id": "5420323438508155202", "callback_data": "status_add_srv", "style": "success"}])
    kb.append([{"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "system_settings", "style": "primary"}])
    return {"inline_keyboard": kb}

def collect_status_rows(service_name):
    """For one watched service, find every country + OTP rate configured for
    it across all four panels (StexSMS/Voltx/Zebrasms/Yesms), deduplicated."""
    srv_upper = service_name.strip().upper()
    rows = []
    seen_countries = set()
    for provider in ("stex",):
        countries = bot_settings.get(f"{provider}_services", {}).get(srv_upper, {})
        rates = bot_settings.get(f"{provider}_service_rates", {}).get(srv_upper, {})
        for country in countries:
            if country in seen_countries:
                continue
            seen_countries.add(country)
            rate = bot_settings.get("otp_reward", 0.0) if (IS_CHILD or global_rate_on()) else rates.get(country, bot_settings.get("otp_reward", 0.0))
            rows.append((country, rate))
    return rows

def get_all_configured_services():
    """Union of every service name that has country/rate data configured in
    any of the four panels (StexSMS/Voltx/Zebrasms/Yesms)."""
    services = set()
    for provider in ("stex",):
        services.update(bot_settings.get(f"{provider}_services", {}).keys())
    return services

def build_status_report_text():
    apps = bot_settings.get("premium_apps", {})
    # 🌟 FIX: previously ONLY services manually added via "STATUS Services"
    # were ever shown, so a service that was fully configured with country +
    # OTP rate in the panels but never separately whitelisted here simply
    # never appeared. Now the curated list (admin-chosen order) is shown
    # first, and any other configured service is added automatically.
    curated = bot_settings.get("status_services", [])
    seen = set()
    services = []
    for srv in curated:
        key = srv.strip().upper()
        if key not in seen:
            seen.add(key)
            services.append(srv)
    for key in sorted(get_all_configured_services()):
        if key not in seen:
            seen.add(key)
            services.append(key)
    blocks = []
    for srv in services:
        srv_key = srv.strip().upper()
        app_data = apps.get(srv_key, {})
        icon = app_data.get("char", "📱")
        eid = app_data.get("id")
        app_html = f'<tg-emoji emoji-id="{eid}">{icon}</tg-emoji>' if eid else icon
        rows = collect_status_rows(srv)
        if not rows:
            continue
        lines = [f"{app_html} <b>{html.escape(srv)}</b> \""]
        for country, rate in rows:
            flag_char, flag_id = get_country_flag_info(country)
            flag_html = f'<tg-emoji emoji-id="{flag_id}">{flag_char}</tg-emoji>' if flag_id else flag_char
            cname = country.split(" (")[0].upper()
            lines.append(f"├ {flag_html} {html.escape(cname)} — {rate}৳")
        blocks.append("\n".join(lines))
    if not blocks:
        body = "└ <i>No services added yet.</i>"
    else:
        body = "\n━━━━━━━━━━━━━━━\n".join(blocks)
    date_str = datetime.now().strftime("%m/%d/%Y")
    return f"{body}\n━━━━━━━━━━━━━━━\n📅 Date: {date_str}"

def status_kb():
    return {"inline_keyboard": [
        [{"text": "Refresh", "icon_custom_emoji_id": "5375338737028841420", "callback_data": "status_refresh", "style": "primary"}],
        [{"text": "Close", "icon_custom_emoji_id": "5420130255174145507", "callback_data": "status_close", "style": "danger"}]
    ]}

def fj_settings_keyboard():
    status_text = 'ON' if bot_settings['fj_on'] else 'OFF'
    status_icon = "5352694861990501856" if bot_settings['fj_on'] else "5318840353510408444"
    kb = [[{"text": f"STATUS: {status_text}", "icon_custom_emoji_id": status_icon, "callback_data": "toggle_fj", "style": "primary"}]]
    for idx, ch in enumerate(bot_settings["fj_channels"]):
        kb.append([{"text": f"Delete: {ch}", "icon_custom_emoji_id": "5420130255174145507", "callback_data": f"del_fj_{idx}", "style": "danger"}])
    kb.append([{"text": "Add Channel", "icon_custom_emoji_id": "5420323438508155202", "callback_data": "add_fj", "style": "success"}])
    kb.append([{"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "system_settings", "style": "primary"}])
    return {"inline_keyboard": kb}

def admin_settings_keyboard():
    kb = []
    for idx, adm in enumerate(bot_settings["admins"]):
        text_btn = f"Owner: {adm}" if adm == OWNER_ID else f"Delete: {adm}"
        icon_id = "5353032893096567467" if adm == OWNER_ID else "5420130255174145507"
        cb_data = "ignore" if adm == OWNER_ID else f"del_adm_{idx}"
        kb.append([{"text": text_btn, "icon_custom_emoji_id": icon_id, "callback_data": cb_data, "style": "danger" if adm != OWNER_ID else "primary"}])
    kb.append([{"text": "Add Admin", "icon_custom_emoji_id": "5420323438508155202", "callback_data": "add_adm", "style": "success"}])
    kb.append([{"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "system_settings", "style": "primary"}])
    return {"inline_keyboard": kb}

def otp_groups_list_keyboard():
    kb = [[{"text": "Edit OTP Button Link", "icon_custom_emoji_id": "5420517437885943844", "callback_data": "edit_otp_link", "style": "primary"}]]
    for idx, fg in enumerate(bot_settings["fw_groups"]):
        kb.append([{"text": f"Group: {fg['chat_id']}", "icon_custom_emoji_id": "5193063022226086560", "callback_data": f"manage_fw_{idx}", "style": "primary"}])
    kb.append([{"text": "Add Forward Group", "icon_custom_emoji_id": "5420323438508155202", "callback_data": "add_fw", "style": "success"}])
    for idx, rg in enumerate(bot_settings.get("range_groups", [])):
        kb.append([{"text": f"Range: {rg['chat_id']}", "icon_custom_emoji_id": "5193063022226086560", "callback_data": f"manage_rg_{idx}", "style": "primary"}])
    kb.append([{"text": "Add Range Group", "icon_custom_emoji_id": "5420323438508155202", "callback_data": "add_rg", "style": "success"}])
    kb.append([{"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "system_settings", "style": "danger"}])
    return {"inline_keyboard": kb}

def specific_rg_group_keyboard(idx):
    rg = bot_settings["range_groups"][idx]
    st = "ON ✅" if rg.get("show_country") else "OFF ❌"
    kb = [[{"text": f"Country : (ISO)  {st}", "callback_data": f"rgcty_{idx}", "style": "primary"}],
          [{"text": "Delete Range Group", "icon_custom_emoji_id": "5422557736330106570", "callback_data": f"del_rg_{idx}", "style": "danger"}],
          [{"text": "Back to Groups", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "manage_otp_groups", "style": "primary"}]]
    return {"inline_keyboard": kb}

def nexor_control_keyboard():
    return {"inline_keyboard": [
        [{"text": "Add Nexor Key", "icon_custom_emoji_id": "5420323438508155202", "callback_data": "nxr_addkey", "style": "success"},
         {"text": "View/Del Keys", "icon_custom_emoji_id": "5422557736330106570", "callback_data": "nxr_keys", "style": "danger"}],
        [{"text": f"Nexor Rate: {bot_settings.get('nexor_rate', 0.0)} TK", "icon_custom_emoji_id": "5190576863226933563", "callback_data": "nxr_rate", "style": "primary"}],
        [{"text": "Upload Nexor Numbers", "icon_custom_emoji_id": "5353001161878182134", "callback_data": "nxr_upload", "style": "success"}],
        [{"text": "No-OTP Numbers", "icon_custom_emoji_id": "5352877703043258544", "callback_data": "nxr_noop", "style": "primary"}],
        [{"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "system_settings", "style": "primary"}]
    ]}

def nexor_control_text():
    nb = sum(len(b["numbers"]) for b in number_batches.values() if b.get("provider") == "nexor")
    return render_body_text(
        f"🌐 <b>NEXOR CONTROL</b>\n━━━━━━━━━━━━━━━\n"
        f"🔑 API Keys: <b>{len(bot_settings.get('nexor_keys', []))}</b>\n"
        f"💰 Nexor Rate: <b>{bot_settings.get('nexor_rate', 0.0)} TK/OTP</b>\n"
        f"📦 Nexor Stock: <b>{nb}</b>\n"
        f"<i>Nexor নাম্বার ফাইল আপলোড করুন, সার্ভিস/কান্ট্রি দিন। OTP Nexor API থেকে আসবে।</i>")

def ivas_push_url():
    try:
        return get_public_base() + "/ivas/push"
    except Exception:
        return "(set API Base URL first)/ivas/push"

def ivas_control_keyboard():
    return {"inline_keyboard": [
        [{"text": f"IVAS Rate: {bot_settings.get('ivas_rate', 0.0)} TK", "icon_custom_emoji_id": "5190576863226933563", "callback_data": "iva_rate", "style": "primary"}],
        [{"text": "Upload IVAS Numbers", "icon_custom_emoji_id": "5353001161878182134", "callback_data": "iva_upload", "style": "success"}],
        [{"text": "New Push Key", "icon_custom_emoji_id": "5420323438508155202", "callback_data": "iva_newkey", "style": "danger"}],
        [{"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "system_settings", "style": "primary"}]
    ]}

def ivas_control_text():
    nb = sum(len(b["numbers"]) for b in number_batches.values() if b.get("provider") == "ivas")
    return render_body_text(
        f"📡 <b>IVAS CONTROL</b>\n━━━━━━━━━━━━━━━\n"
        f"💰 IVAS Rate: <b>{bot_settings.get('ivas_rate', 0.0)} TK/OTP</b>\n"
        f"📦 IVAS Stock: <b>{nb}</b>\n\n"
        f"🔗 Push URL:\n<code>{html.escape(ivas_push_url())}</code>\n"
        f"🔑 Push Key:\n<code>{html.escape(_ivas_key())}</code>\n\n"
        f"<i>ivasms প্যানেলে Captcha থাকায় লগইন আপনার ব্রাউজারে হবে। IVMS_bot.py চালালে প্যানেলের OTP এই বটে চলে আসবে।</i>")

def nexor_noop_list():
    """Nexor numbers that were given out, are no longer being watched, and never got an OTP."""
    return [(d, m) for d, m in nexor_log.items() if not m.get("otp") and d not in nexor_assigned]

def nexor_noop_keyboard():
    n = len(nexor_noop_list())
    return {"inline_keyboard": [
        [{"text": f"Download TXT ({n})", "icon_custom_emoji_id": "5257969839313526622", "callback_data": "nxr_noop_dl", "style": "primary"}],
        [{"text": "Re-add to Nexor Stock", "icon_custom_emoji_id": "5375338737028841420", "callback_data": "nxr_noop_readd", "style": "success"}],
        [{"text": "Clear List", "icon_custom_emoji_id": "5422557736330106570", "callback_data": "nxr_noop_clear", "style": "danger"}],
        [{"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "nxr_main", "style": "primary"}]
    ]}

def nexor_noop_text():
    return render_body_text(f"📭 <b>NO-OTP NUMBERS</b>\n━━━━━━━━━━━━━━━\nOTP আসেনি এমন Nexor নাম্বার: <b>{len(nexor_noop_list())}</b>\n<i>TXT ডাউনলোড করে আবার আপলোড করুন, অথবা সরাসরি স্টকে ফেরত দিন।</i>")

def api_groups_keyboard():
    kb = []
    for idx, g in enumerate(bot_settings.get("api_groups", [])):
        kb.append([{"text": f"Delete: {g}", "icon_custom_emoji_id": "5420130255174145507", "callback_data": f"nxr_gdel_{idx}", "style": "danger"}])
    kb.append([{"text": "Add Group", "icon_custom_emoji_id": "5420323438508155202", "callback_data": "nxr_gadd", "style": "success"}])
    kb.append([{"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "system_settings", "style": "primary"}])
    return {"inline_keyboard": kb}

def api_groups_text():
    return render_body_text("🔌 <b>API GROUP</b>\n━━━━━━━━━━━━━━━\n<i>এই গ্রুপে কেউ <code>api</code> লিখলে (বট স্টার্ট করা থাকলে) তার API অটো চালু হবে। বটকে গ্রুপে অ্যাডমিন বানান।</i>")

def sl_control_keyboard():
    return {"inline_keyboard": [
        [{"text": "Add SL Key", "icon_custom_emoji_id": "5420323438508155202", "callback_data": "add_sl_key", "style": "success"},
         {"text": "View/Del Keys", "icon_custom_emoji_id": "5422557736330106570", "callback_data": "view_sl_keys", "style": "danger"}],
        [{"text": "SL Ranges", "icon_custom_emoji_id": "5192739271886282680", "callback_data": "slr_main", "style": "success"}],
        [{"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "system_settings", "style": "primary"}]
    ]}

def mk_control_keyboard():
    return {"inline_keyboard": [
        [{"text": "Add MK Key", "icon_custom_emoji_id": "5420323438508155202", "callback_data": "add_mk_key", "style": "success"},
         {"text": "View/Del Keys", "icon_custom_emoji_id": "5422557736330106570", "callback_data": "view_mk_keys", "style": "danger"}],
        [{"text": "Test MK Key (Whoami)", "icon_custom_emoji_id": "5190781475468915802", "callback_data": "test_mk_key", "style": "primary"}],
        [{"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "system_settings", "style": "primary"}]
    ]}

def stex_control_keyboard():
    is_console = _is_stex_console_only()
    mode_btn_text = "Mode: Console Only 🛑" if is_console else "Mode: Number Fetching ✅"
    mode_btn_style = "danger" if is_console else "success"
    return {"inline_keyboard": [
        [{"text": mode_btn_text, "icon_custom_emoji_id": "5420323438508155202", "callback_data": "toggle_stex_mode", "style": mode_btn_style}],
        [{"text": "Add StexSMS Key", "icon_custom_emoji_id": "5420323438508155202", "callback_data": "add_stex_key", "style": "success"},
         {"text": "View/Del Keys", "icon_custom_emoji_id": "5422557736330106570", "callback_data": "view_stex_keys", "style": "danger"}],
        [{"text": "Test Stex Keys", "icon_custom_emoji_id": "5190781475468915802", "callback_data": "test_stex_keys", "style": "primary"},
         {"text": "Manage StexSMS Services", "icon_custom_emoji_id": "5192739271886282680", "callback_data": "manage_stex_srv", "style": "success"}],
        [{"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "system_settings", "style": "primary"}]
    ]}

def specific_fw_group_keyboard(idx):
    group = bot_settings["fw_groups"][idx]
    kb = []
    for b_idx, btn in enumerate(group.get("buttons", [])):
        kb.append([{"text": f"Del: {btn['text']}", "icon_custom_emoji_id": "5420130255174145507", "callback_data": f"del_fwbtn_{idx}_{b_idx}", "style": "danger"}])
    
    kb.append([{"text": "Add Inline Button", "icon_custom_emoji_id": "5420323438508155202", "callback_data": f"add_fwbtn_{idx}", "style": "success"}])
    kb.append([{"text": "Delete Entire Group", "icon_custom_emoji_id": "5422557736330106570", "callback_data": f"del_fw_{idx}", "style": "danger"}])
    kb.append([{"text": "Back to Groups", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "manage_otp_groups", "style": "primary"}])
    return {"inline_keyboard": kb}

def TGZ_control_keyboard():
    w_status = "ON" if bot_settings["withdraw_on"] else "OFF"
    sup_status = "ON" if bot_settings.get("support_link") else "OFF"
    grp_status = "ON" if bot_settings.get("w_group") else "OFF"
    return {"inline_keyboard": [
        [{"text": f"WITHDRAW: {w_status}", "icon_custom_emoji_id": "5348469219761626211", "callback_data": "TGZ_toggle_w", "style": "primary"}],
        [{"text": f"MIN WITHDRAW: {bot_settings['min_withdraw']}", "icon_custom_emoji_id": "5352877703043258544", "callback_data": "TGZ_min_w", "style": "success"},
         {"text": f"OTP REWARD: {bot_settings['otp_reward']}", "icon_custom_emoji_id": "5190576863226933563", "callback_data": "TGZ_otp_r", "style": "primary"}],
        [{"text": f"REFER REWARD: {bot_settings['refer_reward']}", "icon_custom_emoji_id": "5420396762189831222", "callback_data": "TGZ_ref_r", "style": "success"},
         {"text": f"COOLDOWN: {bot_settings['cooldown']}s", "icon_custom_emoji_id": "5337172996211648018", "callback_data": "TGZ_cool", "style": "primary"}],
        [{"text": f"NUM/REQ: {bot_settings['num_req']}", "icon_custom_emoji_id": "5337132498965010628", "callback_data": "TGZ_num_req", "style": "success"},
         {"text": f"NUM/SHARE: {bot_settings['num_share']}", "icon_custom_emoji_id": "5352862640592949843", "callback_data": "TGZ_num_share", "style": "primary"}],
        [{"text": f"RATE MODE: {'GLOBAL (ALL)' if bot_settings.get('rate_global', True) else 'PER COUNTRY'}", "icon_custom_emoji_id": "5190576863226933563", "callback_data": "TGZ_rate_mode", "style": "danger"}],
        [{"text": f"REF COMMISSION: {bot_settings.get('ref_commission', 0.0)}", "icon_custom_emoji_id": "5420396762189831222", "callback_data": "TGZ_ref_comm", "style": "success"}],
        [{"text": f"SUPPORT LINK: {sup_status}", "icon_custom_emoji_id": "5420145051336485498", "callback_data": "TGZ_sup_link", "style": "success"},
         {"text": "W. METHODS", "icon_custom_emoji_id": "5190899075968441286", "callback_data": "manage_w_methods", "style": "primary"}],
        [{"text": f"W. GROUP: {grp_status}", "icon_custom_emoji_id": "5420517437885943844", "callback_data": "TGZ_w_group", "style": "success"},
         {"text": f"API URL: {'SET' if bot_settings.get('api_base_url') else 'AUTO'}", "icon_custom_emoji_id": "5420517437885943844", "callback_data": "TGZ_api_url", "style": "primary"}],
        [{"text": "BACK", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "system_settings", "style": "danger"}]
    ]}

def w_methods_keyboard():
    kb = []
    for idx, m in enumerate(bot_settings["w_methods"]):
        kb.append([{"text": f"Delete: {m}", "icon_custom_emoji_id": "5420130255174145507", "callback_data": f"del_wm_{idx}", "style": "danger"}])
    kb.append([{"text": "Add Method", "icon_custom_emoji_id": "5420323438508155202", "callback_data": "add_wm", "style": "success"}])
    kb.append([{"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "TGZ_control", "style": "primary"}])
    return {"inline_keyboard": kb}

# ==========================================
# Message Handler
# ==========================================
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
        for u_id in [u for u in list(all_known_users) if not is_agent_user(u)]:
            try:
                b_session.post(url, json={"chat_id": u_id, "text": txt, "parse_mode": "HTML", "disable_web_page_preview": True}, timeout=5)
            except: pass
            time.sleep(0.035)
    threading.Thread(target=simple_broadcast, args=(broadcast_txt,)).start()
    
    user_states.pop(chat_id, None)
    temp_data.pop(chat_id, None)

def handle_group_api(msg):
    """Someone writes `api` in an admin-approved group -> enable their API."""
    text = (msg.get("text") or "").strip().lower()
    if not (text in ("api", "/api") or text.startswith("/api@")):
        return
    chat = msg["chat"]
    allowed = [str(g).strip().lower() for g in bot_settings.get("api_groups", [])]
    uname = ("@" + chat["username"]).lower() if chat.get("username") else ""
    if str(chat["id"]) not in allowed and (not uname or uname not in allowed):
        return
    frm = msg.get("from") or {}
    uid = frm.get("id")
    if not uid or frm.get("is_bot"):
        return

    def reply(t):
        payload = {"chat_id": chat["id"], "text": t, "parse_mode": "HTML", "disable_web_page_preview": True,
                   "reply_to_message_id": msg["message_id"], "allow_sending_without_reply": True}
        _send_with_fallback("sendMessage", payload, t)

    started = False
    try:
        started = db.collection('users').document(str(uid)).get().exists
    except Exception:
        pass
    if not started:
        reply(f"⚠️ আগে বট স্টার্ট করুন: @{html.escape(BOT_USERNAME)}")
        return
    if is_user_banned(uid):
        return
    if get_user(uid).get("api_enabled", False):
        reply("ℹ️ API already enabled ✅")
        return
    set_user_api_enabled(uid, True)
    reply("✅ API enable done ✅")

def handle_message(msg):
    global total_uploaded_stats
    chat_id = msg["chat"]["id"]
    chat_type = msg["chat"].get("type", "private")
    
    if chat_type != "private":
        if chat_type in ("group", "supergroup"):
            try:
                if guard_process_message(msg):
                    return
            except Exception as exc:
                print(f"Group guard error: {exc}")
            try:
                handle_group_api(msg)
            except Exception as exc:
                print(f"Group API handler error: {exc}")
        return
        
    text = msg.get("text", "")

    # --- REFERRAL: save inviter FIRST (before the user's account gets created below) ---
    if text.startswith("/start"):
        _p = text.split()
        if len(_p) > 1 and _p[1].isdigit():
            _inv = int(_p[1])
            if _inv != chat_id:
                try:
                    _doc = db.collection('users').document(str(chat_id)).get()
                    _d = _doc.to_dict() if _doc.exists else {}
                    if not _d.get("referred_by") and not _d.get("total_otps", 0) and not _d.get("ref_paid"):
                        u_ref = get_user(chat_id)
                        db.collection('users').document(_uid_key(chat_id)).set({"referred_by": _inv, "ref_paid": False}, merge=True)
                        u_ref["referred_by"] = _inv
                        u_ref["ref_paid"] = False
                except Exception as e:
                    print(f"Referral setup error for {chat_id}: {e}")

    register_user_local(chat_id) # 🌟 Save User locally for Free Broadcasts!
    sync_user_display_name(chat_id, msg) # 🌟 Keep name fresh for the Leader Board

    if is_user_banned(chat_id):
        send_message(chat_id, render_body_text("🚫 <b>You are banned from using this bot!</b>\nIf you think this is a mistake, please contact support."))
        return
    
    if not check_force_join(chat_id):
        send_force_join_msg(chat_id)
        return
        
    if agent_gate(chat_id, text):
        return

    MAIN_MENU_CMDS = ["Agent Control", "GET NUMBER", "Refer", "WITHDRAWAL", "SUPPORT", "Admin Panel", "2FA ONLINE", "STATUS", "Leader Board", "API DOCUMENT"]
    
    is_main_cmd = False
    if text in MAIN_MENU_CMDS or text.startswith("/start"):
        if chat_id in user_states: del user_states[chat_id]
        if chat_id in temp_data: del temp_data[chat_id]
        is_main_cmd = True
    
    if chat_id in user_states and not is_main_cmd:
        state = user_states[chat_id]
        
        # --- User Management Flows ---
        if state == "wait_for_um_bal_uid" and text:
            if text.strip().isdigit() and is_agent_user(int(text.strip())):
                send_message(chat_id, render_body_text("🚫 এই user একজন Agent-এর user। এটা শুধু সংশ্লিষ্ট Agent Control থেকে করা যাবে।"), reply_markup=get_cancel_kb())
                return
            target_uid_str = text.strip()
            if not target_uid_str.isdigit():
                send_message(chat_id, render_body_text("❌ Invalid ID! Please send a numeric User ID."), reply_markup=get_cancel_kb())
                return
            target_uid = int(target_uid_str)
            if db:
                doc = db.collection('users').document(str(target_uid)).get()
                if not doc.exists:
                    send_message(chat_id, render_body_text("❌ User not found in database!"), reply_markup=get_cancel_kb())
                    return
                current_bal = doc.to_dict().get('balance', 0.0)
                temp_data[chat_id]["target_uid"] = target_uid
                user_states[chat_id] = "wait_for_um_bal_amt"
                send_message(chat_id, render_body_text(f"✅ User found!\n💰 Current Balance: {current_bal} ৳\n\n📝 Send the amount to ADD (e.g. 50) or REMOVE (e.g. -50):"), reply_markup=get_cancel_kb())
            return

        elif state == "wait_for_um_bal_amt" and text:
            try:
                amt = float(text.strip())
                target_uid = temp_data[chat_id]["target_uid"]
                update_balance(target_uid, amt)
                send_message(chat_id, render_body_text(f"{PEM['ok']} Balance updated successfully for {target_uid}!"), reply_markup=main_menu(chat_id))
                send_message(target_uid, render_body_text(f"🔔 Your balance has been adjusted by <b>{amt} ৳</b> by an Admin."))
                del user_states[chat_id]
                del temp_data[chat_id]
            except ValueError:
                send_message(chat_id, render_body_text("❌ Invalid amount! Please send a number."), reply_markup=get_cancel_kb())
            return

        elif state == "wait_for_um_ban_uid" and text:
            if text.strip().isdigit() and is_agent_user(int(text.strip())):
                send_message(chat_id, render_body_text("🚫 এই user একজন Agent-এর user। এটা শুধু সংশ্লিষ্ট Agent Control থেকে করা যাবে।"), reply_markup=get_cancel_kb())
                return
            target_uid_str = text.strip()
            if not target_uid_str.isdigit():
                send_message(chat_id, render_body_text("❌ Invalid ID!"), reply_markup=get_cancel_kb())
                return
            target_uid = int(target_uid_str)
            if db:
                doc_ref = db.collection('users').document(str(target_uid))
                doc = doc_ref.get()
                if not doc.exists:
                    send_message(chat_id, render_body_text("❌ User not found in database!"), reply_markup=get_cancel_kb())
                    return
                current_status = doc.to_dict().get("banned", False)
                new_status = not current_status
                doc_ref.update({"banned": new_status})
                
                user_banned_cache[target_uid] = {'banned': new_status, 'time': time.time()}
                
                status_text = "BANNED 🚫" if new_status else "UNBANNED ✅"
                send_message(chat_id, render_body_text(f"✅ User {target_uid} has been {status_text}!"), reply_markup=main_menu(chat_id))
                del user_states[chat_id]
                del temp_data[chat_id]
            return

        elif state == "wait_ul_find" and text:
            t_uid = text.strip()
            if not t_uid.isdigit():
                send_message(chat_id, render_body_text("❌ Invalid ID!"), reply_markup=get_cancel_kb())
                return
            vt, vk = api_users_view(0, only_uid=t_uid)
            send_message(chat_id, vt, reply_markup=vk)
            user_states.pop(chat_id, None)
            temp_data.pop(chat_id, None)
            return

        elif state == "wait_for_um_prof_uid" and text:
            if text.strip().isdigit() and is_agent_user(int(text.strip())):
                send_message(chat_id, render_body_text("🚫 এই user একজন Agent-এর user। এটা শুধু সংশ্লিষ্ট Agent Control থেকে করা যাবে।"), reply_markup=get_cancel_kb())
                return
            target_uid_str = text.strip()
            if not target_uid_str.isdigit():
                send_message(chat_id, render_body_text("❌ Invalid ID!"), reply_markup=get_cancel_kb())
                return
            target_uid = int(target_uid_str)
            if db:
                doc = db.collection('users').document(str(target_uid)).get()
                if not doc.exists:
                    send_message(chat_id, render_body_text("❌ User not found in database!"), reply_markup=get_cancel_kb())
                    return
                data = doc.to_dict()
                is_verified = True if data.get('total_otps', 0) > 0 else data.get('verified', False)
                prof_text = f"""➖➖➖➖➖➖➖➖
👤 <b>USER PROFILE</b>
➖➖➖➖➖➖➖➖
🆔 ID: <code>{target_uid}</code>
💰 Balance: {data.get('balance', 0.0)} ৳
🤝 Total Refers: {data.get('total_refers', 0)}
🔐 Total OTPs: {data.get('total_otps', 0)}
✅ Verified: {is_verified}
🚫 Banned: {data.get('banned', False)}
🔌 API: {'Enabled ✅' if data.get('api_enabled') else 'Disabled 🚫'}
➖➖➖➖➖➖➖➖"""
                kb = {"inline_keyboard": [[{"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "user_management", "style": "primary"}]]}
                send_message(chat_id, render_body_text(prof_text), reply_markup=kb)
                del user_states[chat_id]
                del temp_data[chat_id]
            return

        # --- Menu Design Flow ---
        elif state == "wait_for_menu_text" and text:
            try:
                menu_key = temp_data[chat_id]["menu_key"]
                formatted_html_text = extract_premium_html(msg)
                
                bot_settings["custom_messages"][menu_key]["text"] = formatted_html_text
                save_db()
                
                delete_message(chat_id, msg["message_id"])
                
                preview_text = render_body_text(formatted_html_text)
                success_text = f"{PEM['ok']} <b>Message Body Updated successfully!</b>\n\n🎨 <b>Editing: {menu_key.upper()}</b>\n\nPreview of current Text:\n{preview_text}"
                edit_message(chat_id, temp_data[chat_id]["msg_id"], render_body_text(success_text), reply_markup=menu_edit_options_keyboard(menu_key))
            except Exception as e:
                send_message(chat_id, f"❌ Error saving text: {e}")
            finally:
                if chat_id in user_states: del user_states[chat_id]
                if chat_id in temp_data: del temp_data[chat_id]
            return
            
        elif state == "wait_for_menu_btn" and text:
            try:
                menu_key = temp_data[chat_id]["menu_key"]
                if "-" in text:
                    parts = text.split("-", 1)
                    btn_text = parts[0].strip()
                    btn_url = parts[1].strip()
                    
                    emoji_id = None
                    emoji_char = ""
                    for ent in msg.get("entities", []):
                        if ent.get("type") == "custom_emoji":
                            emoji_id = ent.get("custom_emoji_id")
                            offset = ent.get("offset", 0)
                            length = ent.get("length", 0)
                            b_text = text.encode('utf-16-le')
                            emoji_char = b_text[offset*2:(offset+length)*2].decode('utf-16-le')
                            break
                            
                    if emoji_char:
                        btn_text = btn_text.replace(emoji_char, "").strip()
                        
                    btn_data = {"text": btn_text, "url": btn_url, "style": "primary"}
                    if emoji_id:
                        btn_data["icon_custom_emoji_id"] = emoji_id
                        
                    bot_settings["custom_messages"][menu_key]["buttons"].append(btn_data)
                    save_db()
                    delete_message(chat_id, msg["message_id"])
                    edit_message(chat_id, temp_data[chat_id]["msg_id"], render_body_text(f"{PEM['gear']} <b>Edit Inline Buttons: {menu_key.upper()}</b>"), reply_markup=menu_buttons_list_keyboard(menu_key))
                else:
                    send_message(chat_id, render_body_text(f"{PEM['no']} Invalid format. Use <code>Button Text - https://link.com</code>"))
            except Exception as e:
                 pass
            finally:
                if chat_id in user_states: del user_states[chat_id]
                if chat_id in temp_data: del temp_data[chat_id]
            return

        elif state == "wait_for_test_service" and text:
            temp_data[chat_id]["service"] = text.strip()
            user_states[chat_id] = "wait_for_test_number"
            send_message(chat_id, render_body_text("📝 Send the Number (e.g. +8801712345678):"), reply_markup=get_cancel_kb())
            return
            
        elif state == "wait_for_test_number" and text:
            temp_data[chat_id]["number"] = text.strip()
            user_states[chat_id] = "wait_for_test_otp"
            send_message(chat_id, render_body_text("📝 Send the OTP (e.g. 556677):"), reply_markup=get_cancel_kb())
            return
            
        elif state == "wait_for_test_otp" and text:
            temp_data[chat_id]["otp"] = text.strip()
            user_states[chat_id] = "wait_for_test_lang"
            send_message(chat_id, render_body_text("📝 Send the Language (e.g. EN, AR):"), reply_markup=get_cancel_kb())
            return
            
        elif state == "wait_for_test_lang" and text:
            lang = text.strip().upper()
            if not lang.startswith("#"):
                lang = "#" + lang
                
            srv = temp_data[chat_id]["service"]
            num = temp_data[chat_id]["number"]
            otp = temp_data[chat_id]["otp"]
            
            masked = mask_number(num)
            prem_flag_html = get_flag_info_html(num)
            char, iso = get_flag_and_code(num)
            app_full_name, prem_app_html = get_service_info_html(srv)
            
            lang_name = LANG_MAP.get(lang, "English") if 'LANG_MAP' in globals() else lang.replace("#", "")
            msg_text = render_body_text(f"{prem_flag_html} {iso} | {prem_app_html} {masked} | 💬 {lang_name}")
            
            for fw in bot_settings.get("fw_groups", []):
                kb = [[{"text": f"{otp}", "icon_custom_emoji_id": "5296369303661067030", "copy_text": {"text": otp}, "style": "success"}]]
                temp_row = []
                styles = ["danger", "success", "primary"]
                for i, btn in enumerate(fw.get("buttons", [])):
                    b_obj = {"text": btn["text"], "url": btn["url"], "style": styles[i % 3]}
                    if "icon_custom_emoji_id" in btn: b_obj["icon_custom_emoji_id"] = btn["icon_custom_emoji_id"]
                    temp_row.append(b_obj)
                    if len(temp_row) == 2:
                        kb.append(temp_row)
                        temp_row = []
                if temp_row: kb.append(temp_row)
                send_message(fw["chat_id"], msg_text, reply_markup={"inline_keyboard": kb})
                
            send_message(chat_id, render_body_text(f"{PEM['ok']} Test message formatted and sent to all Forward Groups!"), reply_markup=main_menu(chat_id))
            del user_states[chat_id]
            del temp_data[chat_id]
            return

        elif state == "wait_for_emoji_extract":
            entities = msg.get("entities", [])
            custom_emoji_id = None
            emoji_text = ""
            for ent in entities:
                if ent.get("type") == "custom_emoji":
                    custom_emoji_id = ent.get("custom_emoji_id")
                    offset = ent.get("offset", 0)
                    length = ent.get("length", 0)
                    b_text = msg.get("text", "").encode('utf-16-le')
                    emoji_text = b_text[offset*2:(offset+length)*2].decode('utf-16-le')
                    break
            
            if custom_emoji_id:
                temp_data[chat_id] = {"id": custom_emoji_id, "char": emoji_text}
                user_states[chat_id] = "wait_for_emoji_details"
                send_message(chat_id, render_body_text(f"{PEM['ok']} Emoji ID পাওয়া গেছে: <code>{custom_emoji_id}</code>\n\n📌 এখন এটি সেভ করার জন্য টাইপ এবং নাম লিখুন।\n\n<b>ফরমেট:</b>\n`FLAG | 880 | BD | Bangladesh`\nঅথবা\n`APP | WhatsApp`"), reply_markup=get_cancel_kb())
            else:
                send_message(chat_id, render_body_text(f"{PEM['no']} কোনো Premium Emoji পাওয়া যায়নি! দয়া করে Custom Emoji সেন্ড করুন।"), reply_markup=get_cancel_kb())
            return
            
        elif state == "wait_for_emoji_details" and text:
            parts = [p.strip() for p in text.split("|")]
            mode = parts[0].upper()
            eid = temp_data[chat_id]["id"]
            char = temp_data[chat_id]["char"]
            
            if mode == "FLAG" and len(parts) == 4:
                code, iso, name = parts[1], parts[2], parts[3]
                bot_settings["premium_flags"][code] = {"char": char, "iso": iso.upper(), "name": name, "id": eid}
                save_db()
                send_message(chat_id, render_body_text(f"{PEM['ok']} Flag Emoji সেভ হয়েছে!\nCode: {code} | Name: {name}"), reply_markup=emoji_settings_keyboard())
            elif mode == "APP" and len(parts) == 2:
                name = parts[1]
                bot_settings["premium_apps"][name.upper()] = {"char": char, "id": eid, "name": name.title()}
                save_db()
                send_message(chat_id, render_body_text(f"{PEM['ok']} App Emoji সেভ হয়েছে!\nName: {name}"), reply_markup=emoji_settings_keyboard())
            else:
                send_message(chat_id, render_body_text(f"{PEM['no']} ফরম্যাট ভুল!\n\nসঠিক ফরম্যাট:\n`FLAG | 880 | BD | Bangladesh`\n`APP | WhatsApp`"))
            del user_states[chat_id]
            del temp_data[chat_id]
            return

        elif state in ["wait_for_flag_txt", "wait_for_app_txt"] and "document" in msg:
            doc = msg["document"]
            if not doc["file_name"].endswith(".txt"):
                send_message(chat_id, render_body_text(f"{PEM['no']} Please upload a .txt file only."))
                return
            file_id = doc["file_id"]
            file_info = requests.get(
                f"{BASE_URL}/getFile?file_id={file_id}", timeout=(10, 20)
            ).json()
            file_path = file_info["result"]["file_path"]
            content = requests.get(f"{FILE_URL}{file_path}", timeout=(10, 30)).text
            
            mode = "flags" if state == "wait_for_flag_txt" else "apps"
            count = 0
            
            if mode == "flags":
                for line in content.splitlines():
                    json_match = re.search(r'(\{.*\})', line)
                    if json_match:
                        try:
                            data = json.loads(json_match.group(1))
                            char = data.get("emoji")
                            eid = data.get("id")
                            
                            prefix_str = line[:json_match.start()].strip()
                            code_match = re.search(r'\((\d+)\)', prefix_str)
                            iso_match = re.search(r'\(([A-Za-z]+)\)', prefix_str)
                            
                            if code_match and iso_match and char and eid:
                                code = code_match.group(1)
                                iso = iso_match.group(1).upper()
                                name = prefix_str.replace(f"({code})", "").replace(f"({iso_match.group(1)})", "").replace(char, "").strip()
                                bot_settings["premium_flags"][code] = {"char": char, "iso": iso, "name": name, "id": eid}
                                count += 1
                        except: pass
            else:
                for line in content.splitlines():
                    json_match = re.search(r'(\{.*\})', line)
                    if json_match:
                        try:
                            data = json.loads(json_match.group(1))
                            char = data.get("emoji")
                            eid = data.get("id")
                            
                            name_part = line[:json_match.start()].strip()
                            name = name_part.replace(char, '').strip() if char else name_part
                            
                            if char and eid and name:
                                bot_settings["premium_apps"][name.upper()] = {"char": char, "id": eid, "name": name}
                                count += 1
                        except: pass
            
            save_db()
            send_message(chat_id, render_body_text(f"{PEM['ok']} Successfully loaded {count} Emojis!"), reply_markup=emoji_settings_keyboard())
            del user_states[chat_id]
            return

        elif state == "wait_for_broadcast":
            msg_id = msg["message_id"]
            send_message(chat_id, render_body_text(f"{PEM['ok']} Broadcast started..."))
            threading.Thread(target=broadcast_copymessage, args=(chat_id, msg_id)).start()
            del user_states[chat_id]
            return

        elif state == "wait_for_backup_upload" and "document" in msg:
            doc = msg["document"]
            filename = doc.get("file_name", "").lower()
            if not filename.endswith(".json"):
                send_message(chat_id, render_body_text(f"{PEM['no']} Please upload a .json backup file only."))
                return
            try:
                file_info = requests.get(
                    f"{BASE_URL}/getFile?file_id={doc['file_id']}", timeout=(10, 20)
                ).json()
                file_path = file_info["result"]["file_path"]
                raw_backup = requests.get(f"{FILE_URL}{file_path}", timeout=(10, 30)).content
                # Validate and replace atomically through the local database layer.
                with _sync_lock:   # restore চলাকালে পুরনো ডেটা যেন উপরে লেখা না হয়
                    db.import_bytes(raw_backup)
                    load_db()
                user_cache.clear()
                all_known_users.clear()
                sync_users_list()
                load_api_keys()
                user_banned_cache.clear()
                del user_states[chat_id]
                send_message(chat_id, render_body_text(
                    f"{PEM['ok']} <b>Backup restored successfully!</b>\n"
                    "All settings, users, numbers, balances and withdrawal history are now loaded."
                ), reply_markup=admin_panel_keyboard())
            except Exception as exc:
                print(f"Backup restore error: {exc}")
                send_message(chat_id, render_body_text(
                    f"{PEM['no']} Backup restore failed. The existing data was kept.\n<code>{html.escape(str(exc))}</code>"
                ), reply_markup=get_cancel_kb())
            return

        elif state == "wait_for_txt" and "document" in msg:
            doc = msg["document"]
            if not doc["file_name"].endswith(".txt"):
                send_message(chat_id, render_body_text(f"{PEM['no']} Please upload a .txt file only."))
                return
            file_id = doc["file_id"]
            file_info = requests.get(
                f"{BASE_URL}/getFile?file_id={file_id}", timeout=(10, 20)
            ).json()
            file_path = file_info["result"]["file_path"]
            file_content = requests.get(f"{FILE_URL}{file_path}", timeout=(10, 30)).text
            
            _prov = (temp_data.get(chat_id) or {}).get("provider", "")
            temp_data[chat_id] = {"numbers": file_content.splitlines(), "filename": doc["file_name"], "provider": _prov}
            user_states[chat_id] = "wait_for_service"
            send_message(chat_id, render_body_text(f"{PEM['ok']} File received.\n\n📌 Enter the service name (e.g., WHATSAPP):"), reply_markup=get_cancel_kb())
            return

        elif state == "wait_for_service" and text:
            temp_data[chat_id]["service"] = text.upper()
            user_states[chat_id] = "wait_for_country"
            send_message(chat_id, render_body_text(f"{PEM['ok']} Service set.\n\n{PEM['world']} Enter the country name (e.g., YEMEN):"), reply_markup=get_cancel_kb())
            return

        elif state == "wait_for_country" and text:
            country = text.upper()
            temp_data[chat_id]["country"] = country
            if temp_data[chat_id].get("provider") == "nexor":
                _finalize_batch_upload(chat_id, float(bot_settings.get("nexor_rate", 0.0)))
                return
            if temp_data[chat_id].get("provider") == "ivas":
                _finalize_batch_upload(chat_id, float(bot_settings.get("ivas_rate", 0.0)))
                return
            user_states[chat_id] = "wait_for_file_rate"
            send_message(chat_id, render_body_text(f"{PEM['ok']} Country set.\n\n{PEM['money']} Enter the OTP reward rate for this file (e.g. 5.0):"), reply_markup=get_cancel_kb())
            return

        elif state == "wait_for_file_rate" and text:
            try:
                rate = float(text.strip())
            except ValueError:
                send_message(chat_id, render_body_text("❌ Invalid rate! Please enter a number (e.g. 5.0):"), reply_markup=get_cancel_kb())
                return
                
            _finalize_batch_upload(chat_id, rate)
            return

        elif state == "wait_iva_rate" and text:
            delete_message(chat_id, msg["message_id"])
            try:
                val = float(text.strip())
                if val < 0: raise ValueError
            except ValueError:
                edit_message(chat_id, temp_data[chat_id]["msg_id"], render_body_text("❌ Invalid rate! Send a number (e.g. 0.5):"), reply_markup={"inline_keyboard": [[{"text": "Cancel", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "iva_main", "style": "danger"}]]})
                return
            bot_settings["ivas_rate"] = val
            save_db()
            edit_message(chat_id, temp_data[chat_id]["msg_id"], ivas_control_text(), reply_markup=ivas_control_keyboard())
            del user_states[chat_id]
            del temp_data[chat_id]
            return

        elif state == "wait_nxr_key" and text:
            bot_settings.setdefault("nexor_keys", []).append(text.strip())
            save_db()
            delete_message(chat_id, msg["message_id"])
            edit_message(chat_id, temp_data[chat_id]["msg_id"], nexor_control_text(), reply_markup=nexor_control_keyboard())
            del user_states[chat_id]
            del temp_data[chat_id]
            return

        elif state == "wait_nxr_rate" and text:
            delete_message(chat_id, msg["message_id"])
            try:
                val = float(text.strip())
                if val < 0: raise ValueError
            except ValueError:
                edit_message(chat_id, temp_data[chat_id]["msg_id"], render_body_text("❌ Invalid rate! Send a number (e.g. 0.5):"), reply_markup={"inline_keyboard": [[{"text": "Cancel", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "nxr_main", "style": "danger"}]]})
                return
            bot_settings["nexor_rate"] = val
            save_db()
            edit_message(chat_id, temp_data[chat_id]["msg_id"], nexor_control_text(), reply_markup=nexor_control_keyboard())
            del user_states[chat_id]
            del temp_data[chat_id]
            return

        elif state == "wait_nxr_group" and text:
            bot_settings.setdefault("api_groups", []).append(parse_chat_id(text))
            save_db()
            delete_message(chat_id, msg["message_id"])
            edit_message(chat_id, temp_data[chat_id]["msg_id"], api_groups_text(), reply_markup=api_groups_keyboard())
            del user_states[chat_id]
            del temp_data[chat_id]
            return

        elif state == "wait_for_add_sl_key" and text:
            bot_settings.setdefault("sl_keys", []).append(text.strip())
            save_db()
            delete_message(chat_id, msg["message_id"])
            edit_message(chat_id, temp_data[chat_id]["msg_id"], render_body_text(f"✅ SL API Key Added! Total Keys: {len(bot_settings.get('sl_keys', []))}"), reply_markup=sl_control_keyboard())
            del user_states[chat_id]
            del temp_data[chat_id]
            return

        elif state == "wait_for_add_mk_key" and text:
            mk_list = bot_settings.setdefault("mk_keys", [])
            added = 0
            for line in text.splitlines():
                k = line.strip().strip("'\"")
                if k and k not in mk_list:
                    mk_list.append(k)
                    added += 1
            save_db()
            delete_message(chat_id, msg["message_id"])
            edit_message(chat_id, temp_data[chat_id]["msg_id"], render_body_text(f"✅ MK API Key Added (+{added})! Total Keys: {len(mk_list)}"), reply_markup=mk_control_keyboard())
            del user_states[chat_id]
            del temp_data[chat_id]
            return

        elif state == "wait_for_add_stex_key" and text:
            stex_list = bot_settings.setdefault("stex_keys", [])
            added = 0
            for line in text.splitlines():
                k = line.strip().strip("'\"")
                if k and k not in stex_list:
                    stex_list.append(k)
                    added += 1
            save_db()
            delete_message(chat_id, msg["message_id"])
            edit_message(chat_id, temp_data[chat_id]["msg_id"], render_body_text(f"✅ StexSMS API Key Added (+{added})! Total Keys: {len(stex_list)}"), reply_markup=stex_control_keyboard())
            del user_states[chat_id]
            del temp_data[chat_id]
            return

        elif state == "wait_nx_srv_name" and text:
            srv = text.strip().upper()
            if "stex_services" not in bot_settings: bot_settings["stex_services"] = {}
            if srv not in bot_settings["stex_services"]: bot_settings["stex_services"][srv] = {}
            save_db()
            delete_message(chat_id, msg["message_id"])
            handle_callback({"message": {"chat": {"id": chat_id}, "message_id": temp_data[chat_id]["msg_id"]}, "data": "manage_stex_srv", "id": "internal"})
            del user_states[chat_id]
            return

        elif state == "wait_nx_cnt_name" and text:
            cnt = country_display_name(text)
            srv = temp_data[chat_id]["srv"]
            if cnt not in bot_settings["stex_services"][srv]: bot_settings["stex_services"][srv][cnt] = []
            save_db()
            delete_message(chat_id, msg["message_id"])
            wait_msg_id = temp_data[chat_id]["msg_id"]
            user_states[chat_id] = "wait_nx_cnt_rate"
            temp_data[chat_id] = {"msg_id": wait_msg_id, "srv": srv, "cnt": cnt}
            edit_message(chat_id, wait_msg_id, render_body_text(f"{PEM['money']} Enter OTP Rate for <b>{cnt}</b> (e.g. 0.5):"), reply_markup=get_cancel_kb())
            return

        elif state == "wait_nx_cnt_rate" and text:
            srv, cnt = temp_data[chat_id]["srv"], temp_data[chat_id]["cnt"]
            try:
                rate = float(text.strip())
            except ValueError:
                send_message(chat_id, render_body_text("❌ Invalid rate! Please enter a number (e.g. 0.5):"), reply_markup=get_cancel_kb())
                return
            if "stex_service_rates" not in bot_settings: bot_settings["stex_service_rates"] = {}
            if srv not in bot_settings["stex_service_rates"]: bot_settings["stex_service_rates"][srv] = {}
            bot_settings["stex_service_rates"][srv][cnt] = rate
            save_db()
            delete_message(chat_id, msg["message_id"])
            handle_callback({"message": {"chat": {"id": chat_id}, "message_id": temp_data[chat_id]["msg_id"]}, "data": f"nx_cnt_{srv}_{cnt}", "id": "internal"})
            del user_states[chat_id]
            return

        elif state == "wait_nx_addr" and text:
            srv, cnt = temp_data[chat_id]["srv"], temp_data[chat_id]["cnt"]
            new_range = _clean_rid(text)
            delete_message(chat_id, msg["message_id"])
            is_valid_mk = _is_mk_range(new_range) and bool(re.fullmatch(r"\d+", _mk_range_of(new_range)))
            if not (new_range.isdigit() or is_valid_mk):
                edit_message(chat_id, temp_data[chat_id]["msg_id"], render_body_text("❌ Invalid range! Use digits (e.g. 88017) or RC-<digits> for MK (e.g. RC-23276345).\n\n📝 Send the Range again:"), reply_markup={"inline_keyboard": [[{"text": "Cancel", "icon_custom_emoji_id": "5267490665117275176", "callback_data": _cbd(f"nx_cnt_{srv}_{cnt}"), "style": "danger"}]]})
                return
            bot_settings["stex_services"].setdefault(srv, {}).setdefault(cnt, [])
            if new_range not in bot_settings["stex_services"][srv][cnt]:
                bot_settings["stex_services"][srv][cnt].append(new_range)
                save_db()

            handle_callback({"message": {"chat": {"id": chat_id}, "message_id": temp_data[chat_id]["msg_id"]}, "data": f"nx_cnt_{srv}_{cnt}", "id": "internal"})
            del user_states[chat_id]
            return

        elif state == "wait_api_rng" and text:
            rng = _clean_rid(text)
            delete_message(chat_id, msg["message_id"])
            is_valid_mk = _is_mk_range(rng) and bool(re.fullmatch(r"\d+", _mk_range_of(rng)))
            if not (rng.isdigit() or is_valid_mk):
                edit_message(chat_id, temp_data[chat_id]["msg_id"], render_body_text("❌ Invalid range! Use digits (e.g. 88017) or RC-<digits> for MK (e.g. RC-23276345).\n\n📝 Send the Range again:"), reply_markup=api_rng_cancel_kb())
                return
            temp_data[chat_id]["rng"] = rng
            user_states[chat_id] = "wait_api_rng_price"
            edit_message(chat_id, temp_data[chat_id]["msg_id"], render_body_text(f"{PEM['money']} Send the OTP Price for <b>{rng}</b> (e.g. 0.5):"), reply_markup=api_rng_cancel_kb())
            return

        elif state == "wait_sl_rng" and text:
            rng = text.strip().replace(" ", "")
            delete_message(chat_id, msg["message_id"])
            if not _is_sl_range(rng) or not re.fullmatch(r"[A-Za-z0-9_\-:.]{1,64}", rng):
                edit_message(chat_id, temp_data[chat_id]["msg_id"], render_body_text("❌ Invalid SL range! Format like SLVN-ITA-1.\n\n📝 Send the SL Range again:"), reply_markup=sl_rng_cancel_kb())
                return
            temp_data[chat_id]["rng"] = rng
            user_states[chat_id] = "wait_sl_rng_price"
            edit_message(chat_id, temp_data[chat_id]["msg_id"], render_body_text(f"{PEM['money']} Send the OTP Price for <b>{rng}</b> (e.g. 0.5):"), reply_markup=sl_rng_cancel_kb())
            return

        elif state == "wait_sl_rng_price" and text:
            delete_message(chat_id, msg["message_id"])
            try:
                price = float(text.strip())
                if price < 0: raise ValueError
            except ValueError:
                edit_message(chat_id, temp_data[chat_id]["msg_id"], render_body_text("❌ Invalid price! Send a number (e.g. 0.5):"), reply_markup=sl_rng_cancel_kb())
                return
            rng = temp_data[chat_id]["rng"]
            bot_settings.setdefault("sl_ranges", {})[rng] = price
            save_db()
            edit_message(chat_id, temp_data[chat_id]["msg_id"], render_body_text(f"{PEM['ok']} <b>SL Range {rng} added!</b> ({price} TK/OTP)\n\n" + sl_ranges_text()), reply_markup=sl_ranges_keyboard())
            del user_states[chat_id]
            del temp_data[chat_id]
            return

        elif state == "wait_api_rng_price" and text:
            delete_message(chat_id, msg["message_id"])
            try:
                price = float(text.strip())
                if price < 0: raise ValueError
            except ValueError:
                edit_message(chat_id, temp_data[chat_id]["msg_id"], render_body_text("❌ Invalid price! Send a number (e.g. 0.5):"), reply_markup=api_rng_cancel_kb())
                return
            rng = temp_data[chat_id]["rng"]
            bot_settings.setdefault("api_ranges", {})[rng] = price
            save_db()
            edit_message(chat_id, temp_data[chat_id]["msg_id"], render_body_text(f"{PEM['ok']} <b>Range {rng} added successfully!</b> ({price} TK/OTP)\n\n" + api_ranges_text()), reply_markup=api_ranges_keyboard())
            del user_states[chat_id]
            del temp_data[chat_id]
            return

        elif state == "wait_for_add_wm" and text:
            bot_settings["w_methods"].append(text.strip())
            save_db()
            delete_message(chat_id, msg["message_id"])
            edit_message(chat_id, temp_data[chat_id]["msg_id"], render_body_text("💳 <b>WITHDRAWAL METHODS</b>\n\nManage your withdrawal methods below:"), reply_markup=w_methods_keyboard())
            del user_states[chat_id]
            del temp_data[chat_id]
            return

        elif state == "wait_status_srv_name" and text:
            srv = text.strip()
            if "status_services" not in bot_settings: bot_settings["status_services"] = []
            if srv not in bot_settings["status_services"]:
                bot_settings["status_services"].append(srv)
                save_db()
            delete_message(chat_id, msg["message_id"])
            edit_message(chat_id, temp_data[chat_id]["msg_id"], render_body_text("💠 <b>STATUS Services</b>\nManage the services shown on the STATUS card below:"), reply_markup=status_services_keyboard())
            del user_states[chat_id]
            del temp_data[chat_id]
            return

        elif state == "wait_for_add_fj" and text:
            bot_settings["fj_channels"].append(parse_chat_id(text))
            save_db()
            delete_message(chat_id, msg["message_id"])
            edit_message(chat_id, temp_data[chat_id]["msg_id"], render_body_text("🔗 <b>FORCE JOIN SYSTEM</b>\nManage channels below:\n<i>(Note: For private links, use numeric IDs like -100...)</i>"), reply_markup=fj_settings_keyboard())
            del user_states[chat_id]
            del temp_data[chat_id]
            return
            
        elif state == "wait_for_add_adm" and text:
            if text.isdigit():
                bot_settings["admins"].append(int(text))
                save_db()
            delete_message(chat_id, msg["message_id"])
            edit_message(chat_id, temp_data[chat_id]["msg_id"], render_body_text("👥 <b>ADMIN MANAGEMENT</b>\nManage your bot admins below:"), reply_markup=admin_settings_keyboard())
            del user_states[chat_id]
            del temp_data[chat_id]
            return

        elif state == "wait_for_add_rg_id" and text:
            bot_settings.setdefault("range_groups", []).append({"chat_id": text.strip(), "show_country": False})
            save_db()
            delete_message(chat_id, msg["message_id"])
            edit_message(chat_id, temp_data[chat_id]["msg_id"], render_body_text("🛡 <b>OTP GROUP MANAGEMENT</b>\nManage settings below:"), reply_markup=otp_groups_list_keyboard())
            del user_states[chat_id]
            del temp_data[chat_id]
            return

        elif state == "wait_for_add_fw_id" and text:
            bot_settings["fw_groups"].append({"chat_id": text.strip(), "buttons": []})
            save_db()
            delete_message(chat_id, msg["message_id"])
            edit_message(chat_id, temp_data[chat_id]["msg_id"], render_body_text("🛡 <b>OTP GROUP MANAGEMENT</b>\nManage settings below:"), reply_markup=otp_groups_list_keyboard())
            del user_states[chat_id]
            del temp_data[chat_id]
            return
            
        elif state == "wait_for_add_fw_btn" and text:
            fw_idx = temp_data[chat_id]["fw_idx"]
            if "-" in text:
                parts = text.split("-", 1)
                btn_text = parts[0].strip()
                btn_url = parts[1].strip()
                
                emoji_id = None
                emoji_char = ""
                for ent in msg.get("entities", []):
                    if ent.get("type") == "custom_emoji":
                        emoji_id = ent.get("custom_emoji_id")
                        offset = ent.get("offset", 0)
                        length = ent.get("length", 0)
                        b_text = text.encode('utf-16-le')
                        emoji_char = b_text[offset*2:(offset+length)*2].decode('utf-16-le')
                        break
                
                if emoji_char:
                    btn_text = btn_text.replace(emoji_char, "").strip()
                    
                btn_data = {"text": btn_text, "url": btn_url}
                if emoji_id:
                    btn_data["icon_custom_emoji_id"] = emoji_id
                    
                bot_settings["fw_groups"][fw_idx]["buttons"].append(btn_data)
                save_db()
            delete_message(chat_id, msg["message_id"])
            edit_message(chat_id, temp_data[chat_id]["msg_id"], render_body_text(f"🛡 <b>Manage Group:</b> {bot_settings['fw_groups'][fw_idx]['chat_id']}"), reply_markup=specific_fw_group_keyboard(fw_idx))
            del user_states[chat_id]
            del temp_data[chat_id]
            return
            
        elif state == "wait_for_otp_link" and text:
            bot_settings["otp_link"] = text.strip()
            save_db()
            delete_message(chat_id, msg["message_id"])
            edit_message(chat_id, temp_data[chat_id]["msg_id"], render_body_text("🛡 <b>OTP GROUP MANAGEMENT</b>\nManage settings below:"), reply_markup=otp_groups_list_keyboard())
            del user_states[chat_id]
            del temp_data[chat_id]
            return

        elif state == "set_TGZ":
            msg_id = temp_data[chat_id]["msg_id"]
            key = temp_data[chat_id]["key"]
            try:
                if key in ["min_withdraw", "otp_reward", "refer_reward", "ref_commission"]: bot_settings[key] = float(text)
                elif key in ["cooldown", "num_req", "num_share"]: bot_settings[key] = int(text)
                else: bot_settings[key] = text
                save_db()
                delete_message(chat_id, msg["message_id"])
                edit_message(chat_id, msg_id, render_body_text("🕹 <b>TGZ CONTROL PANEL</b>"), reply_markup=TGZ_control_keyboard())
            except:
                delete_message(chat_id, msg["message_id"])
                edit_message(chat_id, msg_id, render_body_text("🕹 <b>TGZ CONTROL PANEL</b>\n\n❌ Invalid value!"), reply_markup=TGZ_control_keyboard())
            del user_states[chat_id]
            del temp_data[chat_id]
            return

        elif state == "wait_for_withdraw_amount" and text:
            msg_id_to_edit = temp_data[chat_id].get("msg_id")
            try:
                amount = float(text.strip())
                bal = temp_data[chat_id]["balance"]
                min_w = cfg_for(chat_id, 'min_withdraw')
                
                if amount < min_w:
                    if msg_id_to_edit: edit_message(chat_id, msg_id_to_edit, render_body_text(f"❌ Minimum withdrawal is {min_w} ৳!\n💰 Balance: {bal} ৳\n\n📝 Enter again:"), reply_markup=get_cancel_kb())
                    return
                if amount > bal:
                    if msg_id_to_edit: edit_message(chat_id, msg_id_to_edit, render_body_text(f"❌ You don't have enough balance!\n💰 Balance: {bal} ৳\n\n📝 Enter again:"), reply_markup=get_cancel_kb())
                    return
                    
                temp_data[chat_id]["amount"] = amount
                user_states[chat_id] = "wait_for_withdraw_number"
                if msg_id_to_edit:
                    edit_message(chat_id, msg_id_to_edit, render_body_text(f"✅ Amount: {amount} ৳\n\n📱 Now send your <b>{temp_data[chat_id]['method']}</b> account number:"), reply_markup=get_cancel_kb())
            except ValueError:
                if msg_id_to_edit: edit_message(chat_id, msg_id_to_edit, render_body_text("❌ Invalid amount!\n\n📝 Please send a valid number:"), reply_markup=get_cancel_kb())
            return
            
        elif state == "wait_for_2fa_key" and text:
            msg_id_to_edit = temp_data.get(chat_id, {}).get("msg_id")
            delete_message(chat_id, msg.get("message_id")) # ইউজারের মেসেজ ডিলিট

            if not msg_id_to_edit:
                send_message(chat_id, render_body_text("❌ Error: Message not found. Try again."))
                del user_states[chat_id]
                return

            try:
                secret = text.strip().replace(" ", "")
                totp = pyotp.TOTP(secret)
                code = totp.now()
                remaining_time = 30 - (int(time.time()) % 30)
                
                success_txt = (
                    f"━━━━━━━━━━━━━━━\n"
                    f"《 🔐 <b>2FA CODE</b> 》\n"
                    f"━━━━━━━━━━━━━━━\n"
                    f"🔐 <b>CODE:</b> <code>{code}</code>\n"
                    f"━━━━━━━━━━━━━━━\n"
                    f"🕓 <b>EXPIRES IN:</b> {remaining_time}s\n"
                    f"━━━━━━━━━━━━━━━"
                )
                kb = [[{"text": f"Click to copy {code}", "icon_custom_emoji_id": "5353022963132174959", "copy_text": {"text": code}, "style": "success"}],
                      [{"text": "Refresh", "icon_custom_emoji_id": "5420155432272438703", "callback_data": f"ref_2fa_{secret}", "style": "primary"},
                       {"text": "New Code", "icon_custom_emoji_id": "5352552689983067014", "callback_data": "gen_2fa", "style": "danger"}],
                      [{"text": "Close", "icon_custom_emoji_id": "5420130255174145507", "callback_data": "close_msg", "style": "danger"}]]
                
                edit_message(chat_id, msg_id_to_edit, render_body_text(success_txt), reply_markup={"inline_keyboard": kb})
                del user_states[chat_id]
                if chat_id in temp_data: del temp_data[chat_id]
            except Exception:
                error_txt = "━━━━━━━━━━━━━━━\n《 🔑 <b>ENTER 2FA KEY</b> 》\n━━━━━━━━━━━━━━━\n📝 <b>SEND YOUR 2FA SECRET KEY</b>\n━━━━━━━━━━━━━━━\n❌ <b>Invalid Secret Key! Try again.</b>\n━━━━━━━━━━━━━━━"
                cancel_kb = {"inline_keyboard": [[{"text": "Cancel", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "cancel_2fa", "style": "danger"}]]}
                edit_message(chat_id, msg_id_to_edit, render_body_text(error_txt), reply_markup=cancel_kb)
            return

        elif state == "wait_agent_name" and text:
            delete_message(chat_id, msg["message_id"])
            name = re.sub(r"\s+", " ", text).strip()
            mid = temp_data.get(chat_id, {}).get("msg_id")
            if not name or len(name) > 32:
                edit_message(chat_id, mid, render_body_text("❌ নাম ১-৩২ অক্ষরের মধ্যে হতে হবে। আবার লিখুন:"), reply_markup=agent_cancel_kb())
                return
            if _agent_key(name) in _agents():
                edit_message(chat_id, mid, render_body_text("❌ এই Agent Code আগে থেকেই আছে। অন্য নাম লিখুন:"), reply_markup=agent_cancel_kb())
                return
            temp_data[chat_id]["agent_name"] = name
            user_states[chat_id] = "wait_agent_uid"
            edit_message(chat_id, mid, render_body_text(f"👤 <b>{html.escape(name)}</b> এর <b>User ID</b> লিখুন।\n<i>এই User Agent হবে</i>"), reply_markup=agent_cancel_kb())
            return

        elif state == "wait_agent_uid" and text:
            delete_message(chat_id, msg["message_id"])
            raw_uid = text.strip()
            mid = temp_data.get(chat_id, {}).get("msg_id")
            if not raw_uid.isdigit():
                edit_message(chat_id, mid, render_body_text("❌ শুধু numeric User ID দিন। আবার লিখুন:"), reply_markup=agent_cancel_kb())
                return
            name = temp_data[chat_id]["agent_name"]
            key_saved = _agent_key(name)
            _agents()[key_saved] = {"name": name, "uid": int(raw_uid),
                                    "created": datetime.now().isoformat(timespec="seconds"), "cfg": {}}
            save_db()
            user_states.pop(chat_id, None); temp_data.pop(chat_id, None)
            s_text, s_kb = actl_render("main", key_saved, chat_id)
            edit_message(chat_id, mid, s_text, reply_markup=s_kb)
            return

        elif state == "wait_actl" and text:
            delete_message(chat_id, msg["message_id"])
            t = temp_data.get(chat_id, {})
            akey, field, mid = t.get("akey"), t.get("field"), t.get("msg_id")
            ok, info = agent_apply_input(akey, field, text.strip(), t)
            if ok == "NEXT":
                t["field"] = "range_price"
                edit_message(chat_id, mid, render_body_text(info), reply_markup=ac_cancel_kb("rng", akey))
                return
            if not ok:
                edit_message(chat_id, mid, render_body_text(f"❌ {info}\n\n{AC_PROMPTS[field]}"),
                             reply_markup=ac_cancel_kb(AC_FIELD_SCREEN[field], akey))
                return
            user_states.pop(chat_id, None); temp_data.pop(chat_id, None)
            s_text, s_kb = actl_render(AC_FIELD_SCREEN[field], akey, chat_id)
            edit_message(chat_id, mid, s_text, reply_markup=s_kb)
            return

        elif state == "wait_actl_bc":
            t = temp_data.get(chat_id, {})
            akey = t.get("akey")
            user_states.pop(chat_id, None); temp_data.pop(chat_id, None)
            if not akey or akey not in _agents():
                send_message(chat_id, render_body_text("❌ Agent পাওয়া যায়নি।"))
                return
            send_message(chat_id, render_body_text(f"{PEM['ok']} Agent broadcast শুরু হয়েছে..."))
            threading.Thread(target=agent_broadcast, args=(chat_id, msg["message_id"], akey), daemon=True).start()
            return

        elif state == "wait_actl_user" and text:
            delete_message(chat_id, msg["message_id"])
            t = temp_data.get(chat_id, {})
            akey, mode, mid = t.get("akey"), t.get("mode"), t.get("msg_id")
            back_kb = {"inline_keyboard": [[{"text": "Back", "callback_data": _cbd(f"ac:scr:usr:{akey}"), "style": "danger"}]]}
            if t.get("stage") == "amt":
                try:
                    amt = float(text.strip())
                except ValueError:
                    edit_message(chat_id, mid, render_body_text("❌ সঠিক amount দিন (যেমন 50 বা -50):"), reply_markup=ac_cancel_kb("usr", akey))
                    return
                uid = t["uid"]
                update_balance(uid, amt)
                save_db()
                send_message(uid, render_body_text(f"🔔 Your balance has been adjusted by <b>{amt} ৳</b> by your Agent."))
                user_states.pop(chat_id, None); temp_data.pop(chat_id, None)
                s_text, s_kb = actl_render("usr", akey, chat_id)
                edit_message(chat_id, mid, render_body_text(f"{PEM['ok']} Balance updated for {uid}.") + "\n\n" + s_text, reply_markup=s_kb)
                return
            if not text.strip().isdigit():
                edit_message(chat_id, mid, render_body_text("❌ শুধু numeric User ID দিন:"), reply_markup=ac_cancel_kb("usr", akey))
                return
            uid = int(text.strip())
            if not _user_of_agent(uid, akey):
                edit_message(chat_id, mid, render_body_text("🚫 এই user এই Agent-এর নয়।"), reply_markup=ac_cancel_kb("usr", akey))
                return
            if mode == "bal":
                t["uid"] = uid; t["stage"] = "amt"
                edit_message(chat_id, mid, render_body_text(f"💰 Balance: {get_user(uid).get('balance', 0)} ৳\n\nAmount লিখুন (যোগ: 50, কমাতে: -50):"),
                             reply_markup=ac_cancel_kb("usr", akey))
                return
            if mode == "ban":
                doc_ref = db.collection("users").document(str(uid))
                new_status = not bool(doc_ref.get().to_dict().get("banned", False))
                doc_ref.update({"banned": new_status})
                user_banned_cache[uid] = {"banned": new_status, "time": time.time()}
                user_states.pop(chat_id, None); temp_data.pop(chat_id, None)
                s_text, s_kb = actl_render("usr", akey, chat_id)
                edit_message(chat_id, mid, render_body_text(f"{PEM['ok']} User {uid} {'BANNED 🚫' if new_status else 'UNBANNED ✅'}.") + "\n\n" + s_text, reply_markup=s_kb)
                return
            if mode == "prof":
                user_states.pop(chat_id, None); temp_data.pop(chat_id, None)
                edit_message(chat_id, mid, render_body_text(agent_user_profile_text(uid)), reply_markup=back_kb)
                return

        elif state == "wait_for_withdraw_number":
            msg_id_to_edit = temp_data[chat_id].get("msg_id")
            
            method = temp_data[chat_id]["method"]
            amount = temp_data[chat_id]["amount"]
            number = text
            req_id = f"W_{str(uuid.uuid4())[:6].upper()}"
            
            first_name = msg.get("from", {}).get("first_name", "User")
            last_name = msg.get("from", {}).get("last_name", "")
            full_name = f"{first_name} {last_name}".strip()
            
            update_balance(chat_id, -amount)
            pending_withdrawals[req_id] = {"user_id": chat_id, "amount": amount, "method": method, "number": number, "full_name": full_name, "agent": _wd_agent_key(chat_id)}
            
            # Save withdrawal history to the local data file.
            if db:
                try:
                    db.collection('withdrawals').document(req_id).set({
                        "user_id": str(chat_id),
                        "amount": amount,
                        "method": method,
                        "number": number,
                        "full_name": full_name,
                        "status": "pending",
                        "agent": _wd_agent_key(chat_id) or "",
                        "timestamp": local_ops.SERVER_TIMESTAMP
                    })
                except Exception as _wd_exc:
                    print(f"withdraw history save error: {_wd_exc}")
                
            if _wd_target(chat_id):
                admin_msg = f"🎙 <b>NEW WITHDRAWAL REQUEST</b>\n\n👤 <b>USER:</b> <a href='tg://user?id={chat_id}'>{full_name}</a>\n💳 <b>WITHDRAWAL:</b> {amount} TK\n🍏 <b>NUMBER:</b> <code>{number}</code>\n🏦 <b>METHOD:</b> {method}\n\n🧾 <b>REQ ID:</b> {req_id}\n👨‍⚖️ <b>PROCESSED BY ADMIN</b>"
                kb = {"inline_keyboard": [[{"text": "APPROVE", "icon_custom_emoji_id": "5352694861990501856", "callback_data": f"wapp_{req_id}", "style": "success"}, {"text": "REJECT", "icon_custom_emoji_id": "5420130255174145507", "callback_data": f"wrej_{req_id}", "style": "danger"}]]}
                send_message(_wd_target(chat_id), render_body_text(admin_msg), reply_markup=kb)
            
            kb = {"inline_keyboard": [[{"text": "Close", "icon_custom_emoji_id": "5420130255174145507", "callback_data": "close_msg", "style": "danger"}]]}
            success_text = f"{PEM['ok']} Your withdrawal request has been submitted!\n\n🧾 <b>Req ID:</b> {req_id}\n💰 <b>Amount:</b> {amount} ৳\n🏦 <b>Method:</b> {method}\n📱 <b>Number:</b> <code>{number}</code>"
            
            if msg_id_to_edit:
                edit_message(chat_id, msg_id_to_edit, render_body_text(success_text), reply_markup=kb)
            else:
                send_message(chat_id, render_body_text(success_text), reply_markup=kb)
                
            del user_states[chat_id]
            del temp_data[chat_id]
            return

    # --- Regular Commands ---
    if text.startswith("/start"):
        get_user(chat_id)
        
        # --- PROCESS PENDING REFERRAL ---
        if db:
            try:
                doc = db.collection('users').document(str(chat_id)).get()
                if doc.exists:
                    u_data = doc.to_dict()
                    if u_data.get("referred_by") and not u_data.get("ref_paid"):
                        inviter = u_data["referred_by"]
                        db.collection('users').document(str(chat_id)).update({"ref_paid": True})
                        reward = cfg_for(inviter, "refer_reward")
                        update_balance(inviter, reward)
                        inv_key = _uid_key(inviter)
                        db.collection('users').document(inv_key).set({"user_id": _uid_int(inv_key), "total_refers": local_ops.Increment(1)}, merge=True)
                        get_user(inv_key)
                        ref_msg = (
                            f"{PEM['gift']} <b>New Referral !</b>\n"
                            f"------------------\n"
                            f"🔥 <b>You Received {reward} TK</b>\n"
                            f"------------------\n"
                            f"{PEM['user']} <b>From User ID:</b> <code>{chat_id}</code>"
                        )
                        send_message(inviter, render_body_text(ref_msg))
            except Exception as e:
                print(f"Local referral reward deferred for {chat_id}: {e}")
                    
        c_msg = bot_settings["custom_messages"].get("start", {})
        txt = render_body_text(c_msg.get("text", f"{PEM['hi']} Welcome!"))
        kb = []
        for b in c_msg.get("buttons", []):
            b_copy = b.copy()
            if "style" not in b_copy: b_copy["style"] = "primary"
            kb.append([b_copy])
        
        if kb:
            send_message(chat_id, txt, reply_markup={"inline_keyboard": kb})
            send_message(chat_id, render_body_text(f"{PEM['gear']} Navigation Menu:"), reply_markup=main_menu(chat_id))
        else:
            send_message(chat_id, txt, reply_markup=main_menu(chat_id))

    elif text == "Refer":
        u_data = get_user(chat_id)
        ref_link = f"https://t.me/{BOT_USERNAME}?start={chat_id}"
        c_msg = bot_settings["custom_messages"].get("refer", {})
        
        raw_txt = c_msg.get("text", f"{PEM['gift']} Refer").replace("{ref_link}", ref_link).replace("{total_ref}", str(u_data.get('total_refers', 0))).replace("{ref_reward}", str(cfg_for(chat_id, 'refer_reward')))
        _rc = float(cfg_for(chat_id, "ref_commission") or 0)
        raw_txt = raw_txt.replace("{ref_commission}", str(_rc))
        if _rc > 0 and "{ref_commission}" not in c_msg.get("text", ""):
            raw_txt += f"\n{PEM['money']} OTP COMMISSION: <b>{_rc} TK</b> per OTP of your referred users"
        txt = render_body_text(raw_txt)
        
        kb = [[{"text": "COPY LINK", "icon_custom_emoji_id": "5192739271886282680", "copy_text": {"text": ref_link}, "style": "success"}]]
        for b in c_msg.get("buttons", []): 
            b_copy = b.copy()
            if "style" not in b_copy: b_copy["style"] = "primary"
            kb.append([b_copy])
        kb.append([{"text": "CLOSE", "icon_custom_emoji_id": "5420130255174145507", "callback_data": "close_msg", "style": "danger"}])
        
        send_message(chat_id, txt, reply_markup={"inline_keyboard": kb})

    elif text == "WITHDRAWAL":
        if not cfg_for(chat_id, "withdraw_on"):
            send_message(chat_id, render_body_text(f"{PEM['no']} Withdrawals are currently disabled."))
            return
        
        u_data = get_user(chat_id)
        bal = round(float(u_data.get('balance', 0.0) or 0.0), 4)
        total_otp = int(u_data.get('total_otps', 0) or 0)
        total_ref = int(u_data.get('total_refers', 0) or 0)
        
        c_msg = bot_settings["custom_messages"].get("withdrawal", {})
        raw_txt = c_msg.get("text", "Withdrawal").replace("{bal}", str(bal)).replace("{total_otp}", str(total_otp)).replace("{total_ref}", str(total_ref)).replace("{min_w}", str(cfg_for(chat_id, 'min_withdraw')))
        txt = render_body_text(raw_txt)
        
        kb = []
        for m in cfg_for(chat_id, "w_methods"):
            kb.append([{"text": m.strip(), "icon_custom_emoji_id": "5190899075968441286", "callback_data": f"sel_wm_{m.strip()}", "style": "primary"}])
        
        for b in c_msg.get("buttons", []): 
            b_copy = b.copy()
            if "style" not in b_copy: b_copy["style"] = "primary"
            kb.append([b_copy])
        kb.append([{"text": "Cancel", "icon_custom_emoji_id": "5420130255174145507", "callback_data": "close_msg", "style": "danger"}])
        send_message(chat_id, txt, reply_markup={"inline_keyboard": kb})

    elif text == "Admin Panel" and is_admin(chat_id):
        send_message(chat_id, get_admin_text(), reply_markup=admin_panel_keyboard())

    elif text == "GET NUMBER":
        local_srvs = set([b["service"] for b in number_batches.values() if b["numbers"]])
        stex_srvs = set(bot_settings.get("stex_services", {}).keys())
        all_services = local_srvs.union(stex_srvs)
        
        if not all_services:
            send_message(chat_id, render_body_text(f"{PEM['no']} No numbers or services available!"))
        else:
            c_msg = bot_settings["custom_messages"].get("get_number", {})
            txt = render_body_text(c_msg.get("text", f"{PEM['pin']} Select Service"))
            
            apps_db = bot_settings.get("premium_apps", {})
            kb = []
            for s in all_services:
                emoji_id = "5352694861990501856" # Default icon
                for app_key, app_data in apps_db.items():
                    if s.upper() == app_key or s.upper() in app_key or app_key in s.upper():
                        if "id" in app_data:
                            emoji_id = app_data["id"]
                            break
                kb.append([{"text": f"{s}", "icon_custom_emoji_id": emoji_id, "callback_data": f"g_s_{s}", "style": "primary"}])
            
            for b in c_msg.get("buttons", []): 
                b_copy = b.copy()
                if "style" not in b_copy: b_copy["style"] = "primary"
                kb.append([b_copy])
            kb.append([{"text": "Close", "icon_custom_emoji_id": "5420130255174145507", "callback_data": "close_msg", "style": "danger"}])
            
            send_message(chat_id, txt, reply_markup={"inline_keyboard": kb})

    elif text == "2FA ONLINE" or text == "🔐 2FA ONLINE":
        txt = "━━━━━━━━━━━━━━━\n《 🔐 <b>2FA ONLINE</b> 》\n━━━━━━━━━━━━━━━\n<i>Generate your 2FA security code instantly using your secret key.</i>\n━━━━━━━━━━━━━━━"
        kb = [[{"text": "Generate 2fa code", "icon_custom_emoji_id": "5353022963132174959", "callback_data": "gen_2fa", "style": "success"}],
              [{"text": "Close", "icon_custom_emoji_id": "5420130255174145507", "callback_data": "close_msg", "style": "danger"}]]
        send_message(chat_id, render_body_text(txt), reply_markup={"inline_keyboard": kb})

    elif text == "API DOCUMENT":
        try:
            doc_txt, doc_kb = api_doc_message(chat_id)
        except Exception as exc:
            print(f"API DOCUMENT build error for {chat_id}: {exc!r}")
            send_message(chat_id, f"API Document load করা যায়নি: {type(exc).__name__}")
            return
        res = send_message(chat_id, doc_txt, reply_markup=doc_kb)
        if not (res and res.get("ok")):
            print(f"API DOCUMENT send failed for {chat_id}: {res}")

    elif text == "STATUS":
        send_message(chat_id, render_body_text(build_status_report_text()), reply_markup=status_kb())

    elif text == "SUPPORT":
        c_msg = bot_settings["custom_messages"].get("support", {})
        txt = render_body_text(c_msg.get("text", f"{PEM['msg']} Support"))
        if not txt.strip(): txt = render_body_text(f"{PEM['msg']} Support")
        kb = []
        for b in c_msg.get("buttons", []):
            b_copy = b.copy()
            if "style" not in b_copy: b_copy["style"] = "primary"
            kb.append([b_copy])
            
        sup_link = cfg_for(chat_id, "support_link") or ""
        if sup_link:
            kb.insert(0, [{"text": "Contact Support", "icon_custom_emoji_id": "5337302974806922068", "url": sup_link, "style": "success"}])
            
        kb.append([{"text": "Close", "icon_custom_emoji_id": "5420130255174145507", "callback_data": "close_msg", "style": "danger"}])
        send_message(chat_id, txt, reply_markup={"inline_keyboard": kb} if kb else None)

    elif text == "Agent Control" and is_agent(chat_id):
        t_, k_ = actl_render("main", agent_owner_key(chat_id), chat_id)
        send_message(chat_id, t_, reply_markup=k_)

    elif text == "Leader Board":
        send_leaderboard(chat_id)

def build_alltime_leaderboard_section():
    medals = {1: "🥇", 2: "🥈", 3: "🥉"}
    body = ""
    try:
        if not db:
            return "└ <i>Leaderboard unavailable right now.</i>\n"
        top_users = db.collection('users').order_by("total_otps", direction="DESCENDING").without(agent_owner_ids()).limit(10).stream()
        rank = 1
        for u in top_users:
            d = u.to_dict()
            otp_count = d.get("total_otps", 0)
            if otp_count <= 0:
                continue
            name = html.escape(d.get("display_name", "User") or "User")
            rank_icon = medals.get(rank, f"{rank}.")
            body += f"{rank_icon} <b>{name}</b>\n    {PEM['user']} ID: <code>{u.id}</code> │ {PEM['msg']} OTPs: <b>{otp_count}</b>\n\n"
            rank += 1
        if not body:
            body = "└ <i>No OTPs claimed yet. Be the first!</i>\n"
    except Exception:
        body = "└ <i>Failed to load leaderboard. Try again.</i>\n"
    return body

# 🌟 The 7-day board is expensive to recompute (and resets on a 7-day cycle),
# so it's cached and only rebuilt every 8 days - the all-time board above is
# always computed fresh on every 5-second refresh.
_weekly_lb_cache = {"body": "", "built_at": 0}
WEEKLY_LB_REFRESH_SECS = 8 * 24 * 60 * 60   # 8 days
WEEKLY_LB_RESET_SECS = 7 * 24 * 60 * 60     # 7 days

def _reset_weekly_otps_if_due():
    now = time.time()
    last_reset = bot_settings.get("weekly_reset_at", 0)
    if now - last_reset < WEEKLY_LB_RESET_SECS:
        return
    try:
        docs = db.collection('users').where("weekly_otps", ">", 0).stream()
        batch = db.batch()
        n = 0
        for d in docs:
            batch.update(db.collection('users').document(d.id), {"weekly_otps": 0})
            n += 1
            if n >= 400:
                batch.commit()
                batch = db.batch()
                n = 0
        if n:
            batch.commit()
    except Exception as e:
        print(f"❌ Weekly leaderboard reset error: {e}")
    bot_settings["weekly_reset_at"] = now
    save_db()

def build_weekly_leaderboard_section(force=False):
    now = time.time()
    if not force and (now - _weekly_lb_cache["built_at"] < WEEKLY_LB_REFRESH_SECS) and _weekly_lb_cache["body"]:
        return _weekly_lb_cache["body"]

    medals = {1: "🥇", 2: "🥈", 3: "🥉"}
    body = ""
    try:
        if not db:
            body = "└ <i>Leaderboard unavailable right now.</i>\n"
        else:
            _reset_weekly_otps_if_due()
            top_users = db.collection('users').order_by("weekly_otps", direction="DESCENDING").without(agent_owner_ids()).limit(10).stream()
            rank = 1
            for u in top_users:
                d = u.to_dict()
                otp_count = d.get("weekly_otps", 0)
                if otp_count <= 0:
                    continue
                name = html.escape(d.get("display_name", "User") or "User")
                rank_icon = medals.get(rank, f"{rank}.")
                body += f"{rank_icon} <b>{name}</b>\n    {PEM['user']} ID: <code>{u.id}</code> │ {PEM['msg']} OTPs: <b>{otp_count}</b>\n\n"
                rank += 1
            if not body:
                body = "└ <i>No OTPs claimed this week yet.</i>\n"
    except Exception:
        body = "└ <i>Failed to load leaderboard. Try again.</i>\n"

    _weekly_lb_cache["body"] = body
    _weekly_lb_cache["built_at"] = now
    return body

def _build_leaderboard_core(view="both"):
    # 🌟 FIX: added the missing "7-Day" / "All-Time" toggle - the underlying
    # section builders already existed, they just weren't reachable as
    # separate views before.
    updated_at = datetime.now().strftime("%I:%M:%S %p")
    if view == "alltime":
        alltime_body = build_alltime_leaderboard_section()
        return (
            f"━━━━━━━━━━━━━━━\n《 {PEM['crown']} <b>ALL-TIME LEADER BOARD</b> 》\n━━━━━━━━━━━━━━━\n{alltime_body}"
            f"━━━━━━━━━━━━━━━\n<i>{PEM['refresh']} Refreshes every 5 sec • Updated {updated_at}</i>"
        )
    if view == "weekly":
        weekly_body = build_weekly_leaderboard_section()
        return (
            f"━━━━━━━━━━━━━━━\n《 {PEM['crown']} <b>7-DAY LEADER BOARD</b> 》\n━━━━━━━━━━━━━━━\n{weekly_body}"
            f"━━━━━━━━━━━━━━━\n<i>{PEM['refresh']} Refreshes every 8 days • Updated {updated_at}</i>"
        )
    alltime_body = build_alltime_leaderboard_section()
    weekly_body = build_weekly_leaderboard_section()
    return (
        f"━━━━━━━━━━━━━━━\n《 {PEM['crown']} <b>ALL-TIME LEADER BOARD</b> 》\n━━━━━━━━━━━━━━━\n{alltime_body}"
        f"━━━━━━━━━━━━━━━\n《 {PEM['crown']} <b>7-DAY LEADER BOARD</b> 》\n━━━━━━━━━━━━━━━\n{weekly_body}"
        f"━━━━━━━━━━━━━━━\n<i>{PEM['refresh']} All-time refreshes every 5 sec, 7-day every 8 days • Updated {updated_at}</i>"
    )

def build_today_leaderboard_section(limit=5):
    medals = {1: "🥇", 2: "🥈", 3: "🥉"}
    body = ""
    try:
        rows = (db.collection('users').where("today_date", "==", bd_today())
                  .order_by("today_otps", direction="DESCENDING").without(agent_owner_ids()).limit(limit).stream())
        rank = 1
        for u in rows:
            d = u.to_dict()
            n = d.get("today_otps", 0)
            if n <= 0:
                continue
            name = html.escape(d.get("display_name", "User") or "User")
            body += f"{medals.get(rank, str(rank) + '.')} <b>{name}</b> │ {PEM['msg']} <b>{n}</b>\n"
            rank += 1
        if not body:
            body = "└ <i>No OTPs today yet.</i>\n"
    except Exception:
        body = "└ <i>Failed to load today's top.</i>\n"
    return body

def build_leaderboard_text(view="both"):
    updated_at = datetime.now().strftime("%I:%M:%S %p")
    sep = "━━━━━━━━━━━━━━━"
    if view == "today":
        return (f"{sep}\n《 {PEM['calendar']} <b>TODAY TOP</b> 》\n{sep}\n{build_today_leaderboard_section(10)}"
                f"{sep}\n<i>{PEM['refresh']} Resets daily 12:00 AM (BD) • Updated {updated_at}</i>")
    core = _build_leaderboard_core(view)
    top_n = 3 if view == "both" else 5
    return (core + f"\n{sep}\n《 {PEM['calendar']} <b>TODAY TOP</b> 》\n{sep}\n"
            + build_today_leaderboard_section(top_n) + sep)

def leaderboard_kb(view="both"):
    # Only the two requested views are exposed.  There is intentionally no
    # "Both" button; the initial screen may still show both sections.
    row = [
        {"text": "All-Time", "icon_custom_emoji_id": "5352877703043258544", "callback_data": "lb_view_alltime", "style": "primary"},
        {"text": "7-Day", "icon_custom_emoji_id": "5375338737028841420", "callback_data": "lb_view_weekly", "style": "primary"},
        {"text": "Today", "icon_custom_emoji_id": "5413879192267805083", "callback_data": "lb_view_today", "style": "success"},
    ]
    return {"inline_keyboard": [
        row,
        [{"text": "Close", "icon_custom_emoji_id": "5420130255174145507", "callback_data": "lb_close", "style": "danger"}]
    ]}

# 🌟 Tracks open Leader Board messages (and which view each is showing) so we
# can auto-refresh them every 5 seconds.
active_leaderboard_messages = {}

def send_leaderboard(chat_id, view="alltime"):
    res = send_message(chat_id, render_body_text(build_leaderboard_text(view)), reply_markup=leaderboard_kb(view))
    if res and res.get("ok"):
        active_leaderboard_messages[chat_id] = {"msg_id": res["result"]["message_id"], "view": view}

def leaderboard_auto_refresh_thread():
    while True:
        time.sleep(5)  # 5 seconds - only the all-time section is truly recomputed this often
        for cid, info in list(active_leaderboard_messages.items()):
            mid, view = info["msg_id"], info.get("view", "both")
            try:
                res = edit_message(cid, mid, render_body_text(build_leaderboard_text(view)), reply_markup=leaderboard_kb(view))
                if not res or not res.get("ok"):
                    active_leaderboard_messages.pop(cid, None)
            except Exception:
                active_leaderboard_messages.pop(cid, None)


def expire_previous_number(chat_id):
    if chat_id in user_active_sessions:
        prev_data = user_active_sessions[chat_id]
        prev_msg_id = prev_data["msg_id"]
        nums = prev_data["nums"]
        
        # API সিস্টেম থেকে রিমুভ করা যাতে ইনবক্সে আর মেসেজ না যায়
        for num in nums:
            if num in stex_assigned_numbers: del stex_assigned_numbers[num]
            nexor_assigned.pop(re.sub(r"\D", "", str(num)), None)
            ivas_assigned.pop(re.sub(r"\D", "", str(num)), None)
        save_db()
        
        # আগের মেসেজ ইডিট করে Expired বাটন বসানো
        kb = [[{"text": "Number Expired", "icon_custom_emoji_id": "5336997731481193790", "callback_data": "ignore", "style": "danger"}]]
        try:
            edit_message(chat_id, prev_msg_id, render_body_text(f"{PEM['no']} <b>Number Expired</b>"), reply_markup={"inline_keyboard": kb})
        except:
            pass
        del user_active_sessions[chat_id]

# ==========================================
# Callback Query Handler
# ==========================================
def handle_callback(call):
    global total_assigned_stats, total_uploaded_stats
    chat_id = call["message"]["chat"]["id"]
    chat_type = call["message"]["chat"].get("type", "private")
    data = call.get("data", "")
    if data.startswith("nxs_"):
        data = _cb_short.get(data, data)

    # 🌟 Button Loading Fix: বাটন চাপার সাথে সাথেই টেলিগ্রামকে Response দিয়ে দেওয়া, যাতে বাটন আটকে না থাকে!
    if not data.startswith(("test_p_conn_", "wapp_", "wrej_")) and not data.startswith("c_n_") and not data.startswith("g_c_"):
        try: threading.Thread(target=answer_callback, args=(call["id"],)).start()
        except: pass

    if chat_type != "private" and not (data.startswith("wapp_") or data.startswith("wrej_")):
        return

    msg_id = call["message"]["message_id"]

    if IS_CHILD and data.startswith(CHILD_BLOCKED_CB):
        answer_callback(call["id"], "🚫 এই অপশন এই বটে নেই।", show_alert=True)
        return

    if chat_type == "private":
        register_user_local(chat_id)
        sync_user_display_name(chat_id, call)  # 🌟 Keep name fresh even for button-only users

        if is_user_banned(chat_id):
            answer_callback(call["id"], "🚫 You are banned from using this bot!", show_alert=True)
            return

        if data != "check_fj" and not agent_logged_in(chat_id):
            answer_callback(call["id"], "🔐 আগে Agent Code দিন।", show_alert=True)
            return
        if not check_force_join(chat_id) and data != "check_fj":
            send_force_join_msg(chat_id)
            return

    if data == "check_fj":
        if check_force_join(chat_id):
            delete_message(chat_id, msg_id)
            send_message(chat_id, render_body_text(f"{PEM['ok']} Thanks for joining! You can now use the bot."), reply_markup=main_menu(chat_id))
            
            # --- PROCESS PENDING REFERRAL ---
            if db:
                doc = db.collection('users').document(str(chat_id)).get()
                if doc.exists:
                    u_data = doc.to_dict()
                    if u_data.get("referred_by") and not u_data.get("ref_paid"):
                        inviter = u_data["referred_by"]
                        db.collection('users').document(str(chat_id)).update({"ref_paid": True})
                        reward = cfg_for(inviter, "refer_reward")
                        update_balance(inviter, reward)
                        inv_key = _uid_key(inviter)
                        db.collection('users').document(inv_key).set({"user_id": _uid_int(inv_key), "total_refers": local_ops.Increment(1)}, merge=True)
                        get_user(inv_key)
                        ref_msg = (
                            f"{PEM['gift']} <b>New Referral !</b>\n"
                            f"------------------\n"
                            f"🔥 <b>You Received {reward} TK</b>\n"
                            f"------------------\n"
                            f"{PEM['user']} <b>From User ID:</b> <code>{chat_id}</code>"
                        )
                        send_message(inviter, render_body_text(ref_msg))
        else:
            answer_callback(call["id"], "❌ You haven't joined all channels yet!", show_alert=True)
        return

    if data.startswith("ac:") and actl_handle_callback(call, chat_id, msg_id, data):
        return
    if data == "agent_main" and is_admin(chat_id):
        user_states.pop(chat_id, None); temp_data.pop(chat_id, None)
        edit_message(chat_id, msg_id, agent_admin_text(), reply_markup=agent_admin_keyboard())
        return
    if data == "agent_add" and is_admin(chat_id):
        user_states[chat_id] = "wait_agent_name"
        temp_data[chat_id] = {"msg_id": msg_id}
        edit_message(chat_id, msg_id, render_body_text("🔑 Agent Code এর সুন্দর নাম লিখুন।\n<i>এই নামটাই হবে Agent Code</i>"), reply_markup=agent_cancel_kb())
        return
    if data == "agent_gate" and is_admin(chat_id):
        bot_settings["agent_gate_on"] = not bot_settings.get("agent_gate_on", True)
        save_db()
        edit_message(chat_id, msg_id, agent_admin_text(), reply_markup=agent_admin_keyboard())
        return
    if data.startswith("agent_del_") and is_admin(chat_id):
        _agents().pop(data[len("agent_del_"):], None)
        save_db()
        answer_callback(call["id"], "✅ Agent deleted!", show_alert=True)
        edit_message(chat_id, msg_id, agent_admin_text(), reply_markup=agent_admin_keyboard())
        return
    if data == "close_msg":
        delete_message(chat_id, msg_id)

    elif data.startswith("ul_p_") and is_admin(chat_id):
        try: page_n = int(data[5:] or 0)
        except ValueError: page_n = 0
        vt, vk = api_users_view(page_n)
        edit_message(chat_id, msg_id, vt, reply_markup=vk)
        answer_callback(call["id"])

    elif data == "ul_find" and is_admin(chat_id):
        user_states[chat_id] = "wait_ul_find"
        temp_data[chat_id] = {"msg_id": msg_id}
        edit_message(chat_id, msg_id, render_body_text("📝 Send the User ID:"), reply_markup=get_cancel_kb())
        answer_callback(call["id"])

    elif data.startswith("ul_t_") and is_admin(chat_id):
        _, _, uid_s, page_s = data.split("_", 3)
        t_uid = int(uid_s)
        new_state = not get_user(t_uid).get("api_enabled", False)
        set_user_api_enabled(t_uid, new_state)
        if page_s == "f":
            vt, vk = api_users_view(0, only_uid=uid_s)
        else:
            vt, vk = api_users_view(int(page_s))
        edit_message(chat_id, msg_id, vt, reply_markup=vk)
        answer_callback(call["id"], "✅ API ENABLED" if new_state else "🚫 API DISABLED")

    elif data == "api_rng_main" and is_admin(chat_id):
        if chat_id in user_states: del user_states[chat_id]
        if chat_id in temp_data: del temp_data[chat_id]
        edit_message(chat_id, msg_id, render_body_text(api_ranges_text()), reply_markup=api_ranges_keyboard())

    elif data == "api_rng_add" and is_admin(chat_id):
        user_states[chat_id] = "wait_api_rng"
        temp_data[chat_id] = {"msg_id": msg_id}
        edit_message(chat_id, msg_id, render_body_text("📝 Send the Range (digits e.g. 88017 or RC-<digits> for MK e.g. RC-23276345):"), reply_markup=api_rng_cancel_kb())

    elif data.startswith("api_rng_del_") and is_admin(chat_id):
        bot_settings.get("api_ranges", {}).pop(data[len("api_rng_del_"):], None)
        save_db()
        edit_message(chat_id, msg_id, render_body_text(api_ranges_text()), reply_markup=api_ranges_keyboard())

    elif data == "api_doc_full":
        answer_callback(call["id"], "ℹ️ Full document is provided separately.", show_alert=True)

    elif data == "api_regen":
        if not get_user(chat_id).get("api_enabled", False):
            answer_callback(call["id"], "🚫 API is disabled for your account.", show_alert=True)
            return
        ensure_user_api_key(chat_id, regenerate=True)
        doc_txt, doc_kb = api_doc_message(chat_id)
        edit_message(chat_id, msg_id, doc_txt, reply_markup=doc_kb)
        answer_callback(call["id"], "🔄 New key generated. The old key no longer works.", show_alert=True)

    elif data == "lb_close":
        active_leaderboard_messages.pop(chat_id, None)
        delete_message(chat_id, msg_id)

    elif data in ("lb_view_alltime", "lb_view_weekly", "lb_view_today"):
        view = data.replace("lb_view_", "")
        edit_message(chat_id, msg_id, render_body_text(build_leaderboard_text(view)), reply_markup=leaderboard_kb(view))
        if chat_id in active_leaderboard_messages:
            active_leaderboard_messages[chat_id]["view"] = view
        answer_callback(call["id"], f"{PEM['refresh']} Switched!")

    elif data == "status_refresh":
        edit_message(chat_id, msg_id, render_body_text(build_status_report_text()), reply_markup=status_kb())
        answer_callback(call["id"], "🔄 Refreshed!")

    elif data == "status_close":
        delete_message(chat_id, msg_id)

    elif data == "manage_status_srv":
        edit_message(chat_id, msg_id, render_body_text("💠 <b>STATUS Services</b>\nManage the services shown on the STATUS card below:"), reply_markup=status_services_keyboard())

    elif data == "status_add_srv":
        user_states[chat_id] = "wait_status_srv_name"
        temp_data[chat_id] = {"msg_id": msg_id}
        edit_message(chat_id, msg_id, render_body_text(f"{PEM['world']} Enter the service name to track (e.g. 1XBET, TELEGRAM):"), reply_markup={"inline_keyboard": [[{"text": "Cancel", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "manage_status_srv", "style": "danger"}]]})

    elif data.startswith("status_del_srv_"):
        idx = int(data.replace("status_del_srv_", ""))
        services = bot_settings.get("status_services", [])
        if 0 <= idx < len(services):
            services.pop(idx)
            save_db()
        edit_message(chat_id, msg_id, render_body_text("💠 <b>STATUS Services</b>\nManage the services shown on the STATUS card below:"), reply_markup=status_services_keyboard())

    elif data == "cancel_state":
        if chat_id in user_states: del user_states[chat_id]
        if chat_id in temp_data: del temp_data[chat_id]
        delete_message(chat_id, msg_id)

    elif data == "cancel_2fa":
        if chat_id in user_states: del user_states[chat_id]
        if chat_id in temp_data: del temp_data[chat_id]
        txt = "━━━━━━━━━━━━━━━\n《 🔐 <b>2FA ONLINE</b> 》\n━━━━━━━━━━━━━━━\n<i>Generate your 2FA security code instantly using your secret key.</i>\n━━━━━━━━━━━━━━━"
        kb = [[{"text": "Generate 2fa code", "icon_custom_emoji_id": "5353022963132174959", "callback_data": "gen_2fa", "style": "success"}],
              [{"text": "Close", "icon_custom_emoji_id": "5420130255174145507", "callback_data": "close_msg", "style": "danger"}]]
        edit_message(chat_id, msg_id, render_body_text(txt), reply_markup={"inline_keyboard": kb})
        answer_callback(call["id"])

    elif data == "gen_2fa":
        user_states[chat_id] = "wait_for_2fa_key"
        temp_data[chat_id] = {"msg_id": msg_id}
        txt = "━━━━━━━━━━━━━━━\n《 🔑 <b>ENTER 2FA KEY</b> 》\n━━━━━━━━━━━━━━━\n📝 <b>SEND YOUR 2FA SECRET KEY</b>\n━━━━━━━━━━━━━━━"
        kb = {"inline_keyboard": [[{"text": "Cancel", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "cancel_2fa", "style": "danger"}]]}
        edit_message(chat_id, msg_id, render_body_text(txt), reply_markup=kb)
        answer_callback(call["id"])

    elif data.startswith("ref_2fa_"):
        secret = data.replace("ref_2fa_", "")
        try:
            totp = pyotp.TOTP(secret)
            code = totp.now()
            remaining_time = 30 - (int(time.time()) % 30)
            
            success_txt = (
                f"━━━━━━━━━━━━━━━\n"
                f"《 🔐 <b>2FA CODE</b> 》\n"
                f"━━━━━━━━━━━━━━━\n"
                f"🔐 <b>CODE:</b> <code>{code}</code>\n"
                f"━━━━━━━━━━━━━━━\n"
                f"🕓 <b>EXPIRES IN:</b> {remaining_time}s\n"
                f"━━━━━━━━━━━━━━━"
            )
            kb = [[{"text": f"Click to copy {code}", "icon_custom_emoji_id": "5353022963132174959", "copy_text": {"text": code}, "style": "success"}],
                  [{"text": "Refresh", "icon_custom_emoji_id": "5420155432272438703", "callback_data": f"ref_2fa_{secret}", "style": "primary"},
                   {"text": "New Code", "icon_custom_emoji_id": "5352552689983067014", "callback_data": "gen_2fa", "style": "danger"}],
                  [{"text": "Close", "icon_custom_emoji_id": "5420130255174145507", "callback_data": "close_msg", "style": "danger"}]]
            
            edit_message(chat_id, msg_id, render_body_text(success_txt), reply_markup={"inline_keyboard": kb})
        except:
            answer_callback(call["id"], "❌ Error refreshing code!", show_alert=True)

    elif data == "cancel_TGZ_edit":
        if chat_id in user_states: del user_states[chat_id]
        if chat_id in temp_data: del temp_data[chat_id]
        edit_message(chat_id, msg_id, render_body_text("🕹 <b>TGZ CONTROL PANEL</b>"), reply_markup=TGZ_control_keyboard())
        
    elif data == "dummy_alert":
        answer_callback(call["id"], "This feature will be added later!", show_alert=True)
        
    # --- User Management Flows Integration ---
    elif data == "user_management":
        edit_message(chat_id, msg_id, get_user_management_text(), reply_markup=user_management_keyboard())

    elif data == "um_manage_balance":
        user_states[chat_id] = "wait_for_um_bal_uid"
        temp_data[chat_id] = {"msg_id": msg_id}
        edit_message(chat_id, msg_id, render_body_text("📝 Send the User ID to Manage Balance:"), reply_markup=get_cancel_kb())
        
    elif data == "um_ban_unban":
        user_states[chat_id] = "wait_for_um_ban_uid"
        temp_data[chat_id] = {"msg_id": msg_id}
        edit_message(chat_id, msg_id, render_body_text("📝 Send the User ID to Ban or Unban:"), reply_markup=get_cancel_kb())

    elif data == "um_user_profile":
        user_states[chat_id] = "wait_for_um_prof_uid"
        temp_data[chat_id] = {"msg_id": msg_id}
        edit_message(chat_id, msg_id, render_body_text("📝 Send the User ID to View Profile:"), reply_markup=get_cancel_kb())

    # --- Menu Design Integration ---
    elif data == "menu_design_list":
        edit_message(chat_id, msg_id, render_body_text(f"🎨 <b>Menu Design Editor</b>\n\nSelect a menu block to edit its Body Text and Inline Buttons. You can use Premium Emojis too!"), reply_markup=menu_design_list_keyboard())

    elif data == "md_reset_defaults":
        bot_settings["custom_messages"] = DEFAULT_CUSTOM_MESSAGES.copy()
        save_db()
        answer_callback(call["id"], "✅ Resetted to Premium Defaults!", show_alert=True)

    elif data.startswith("md_edit_"):
        answer_callback(call["id"])
        if chat_id in user_states: del user_states[chat_id]
        if chat_id in temp_data: del temp_data[chat_id]
        key = data.replace("md_edit_", "")
        cm_text = render_body_text(bot_settings["custom_messages"].get(key, {}).get("text", "..."))
        try:
            edit_message(chat_id, msg_id, render_body_text(f"🎨 <b>Editing: {key.upper()}</b>\n\nPreview of current Text:\n{cm_text}"), reply_markup=menu_edit_options_keyboard(key))
        except: pass

    elif data.startswith("md_text_"):
        key = data.replace("md_text_", "")
        user_states[chat_id] = "wait_for_menu_text"
        temp_data[chat_id] = {"msg_id": msg_id, "menu_key": key}
        edit_message(chat_id, msg_id, render_body_text(f"📝 <b>Edit Body: {key.upper()}</b>\n\nSend the new text. You can use Premium Emojis directly here.\n(Use standard HTML like <b>bold</b>, <i>italic</i> for formatting)"), reply_markup={"inline_keyboard": [[{"text": "Cancel", "icon_custom_emoji_id": "5267490665117275176", "callback_data": f"md_edit_{key}", "style": "danger"}]]})

    elif data.startswith("md_btns_"):
        answer_callback(call["id"]) 
        if chat_id in user_states: del user_states[chat_id] 
        if chat_id in temp_data: del temp_data[chat_id]
        key = data.replace("md_btns_", "")
        try:
            edit_message(chat_id, msg_id, render_body_text(f"⚙️ <b>Edit Inline Buttons: {key.upper()}</b>"), reply_markup=menu_buttons_list_keyboard(key))
        except: pass

    elif data.startswith("md_addbtn_"):
        key = data.replace("md_addbtn_", "")
        user_states[chat_id] = "wait_for_menu_btn"
        temp_data[chat_id] = {"msg_id": msg_id, "menu_key": key}
        edit_message(chat_id, msg_id, render_body_text(f"➕ <b>Add Button: {key.upper()}</b>\n\nSend custom button in this format:\n<code>Button Text - https://link.com</code>\n\n<i>(Only normal Emojis supported here!)</i>"), reply_markup={"inline_keyboard": [[{"text": "Cancel", "icon_custom_emoji_id": "5267490665117275176", "callback_data": f"md_btns_{key}", "style": "danger"}]]})

    elif data.startswith("md_delbtn_"):
        parts = data.split("_")
        key = parts[2]
        b_idx = int(parts[3])
        if b_idx < len(bot_settings["custom_messages"][key]["buttons"]):
            del bot_settings["custom_messages"][key]["buttons"][b_idx]
            save_db()
            answer_callback(call["id"], "✅ Button Deleted!", show_alert=True)
            edit_message(chat_id, msg_id, render_body_text(f"⚙️ <b>Edit Inline Buttons: {key.upper()}</b>"), reply_markup=menu_buttons_list_keyboard(key))

    elif data.startswith("sel_wm_"):
        method = data.replace("sel_wm_", "")
        bal = get_user(chat_id).get('balance', 0.0)
        min_w = cfg_for(chat_id, 'min_withdraw')
        
        if bal < min_w:
            answer_callback(call["id"], f"❌ আপনার ব্যালেন্স অপর্যাপ্ত! মিনিমাম {min_w} ৳ প্রয়োজন।", show_alert=True)
            return
            
        temp_data[chat_id] = {"method": method, "balance": bal, "msg_id": msg_id}
        user_states[chat_id] = "wait_for_withdraw_amount"
        edit_message(chat_id, msg_id, render_body_text(f"{PEM['ok']} Method: {method}\n💰 Available Balance: {bal} ৳\n\n📝 Enter the amount you want to withdraw (Min: {min_w} ৳):"), reply_markup=get_cancel_kb())
        answer_callback(call["id"])

    elif data == "test_message_flow":
        user_states[chat_id] = "wait_for_test_service"
        temp_data[chat_id] = {}
        edit_message(chat_id, msg_id, render_body_text("🧪 <b>Test Mode</b>\n\n📝 Send the Service Name (e.g., IG):"), reply_markup={"inline_keyboard": [[{"text": "Cancel", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "system_settings", "style": "danger"}]]})

    elif data == "manage_emojis":
        edit_message(chat_id, msg_id, render_body_text(f"{PEM['star']} <b>Premium Emoji Management</b>\n\nUpload your TXT files or manually add them below:"), reply_markup=emoji_settings_keyboard())

    elif data == "up_flags_txt":
        user_states[chat_id] = "wait_for_flag_txt"
        edit_message(chat_id, msg_id, render_body_text("📂 Please upload the <b>Flag Emojis</b> <code>.txt</code> file."), reply_markup={"inline_keyboard": [[{"text": "Cancel", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "manage_emojis", "style": "danger"}]]})

    elif data == "up_apps_txt":
        user_states[chat_id] = "wait_for_app_txt"
        edit_message(chat_id, msg_id, render_body_text("📂 Please upload the <b>Service Apps</b> <code>.txt</code> file."), reply_markup={"inline_keyboard": [[{"text": "Cancel", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "manage_emojis", "style": "danger"}]]})

    elif data == "add_single_emoji":
        user_states[chat_id] = "wait_for_emoji_extract"
        edit_message(chat_id, msg_id, render_body_text("📝 যেকোনো একটি Premium Emoji সেন্ড করুন (যেমন: 🇧🇩 বা 🚫):"), reply_markup={"inline_keyboard": [[{"text": "Cancel", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "manage_emojis", "style": "danger"}]]})

    elif data == "dl_flags_txt":
        content = generate_emoji_txt("flags")
        if content:
            send_document(chat_id, "Flag_Emojis.txt", content)
            answer_callback(call["id"], "✅ Downloaded!")
        else:
            answer_callback(call["id"], "❌ No Flag Emojis found!", show_alert=True)

    elif data == "dl_apps_txt":
        content = generate_emoji_txt("apps")
        if content:
            send_document(chat_id, "Service_Apps.txt", content)
            answer_callback(call["id"], "✅ Downloaded!")
        else:
            answer_callback(call["id"], "❌ No App Emojis found!", show_alert=True)

    elif data == "del_all_flags":
        bot_settings["premium_flags"] = {}
        save_db()
        answer_callback(call["id"], "✅ All Premium Flags Deleted Successfully!", show_alert=True)

    elif data == "broadcast_msg":
        user_states[chat_id] = "wait_for_broadcast"
        edit_message(chat_id, msg_id, render_body_text("📢 <b>Broadcast Mode</b>\n\nSend the message you want to broadcast (Text, Photo, Video, File etc)."), reply_markup={"inline_keyboard": [[{"text": "Cancel", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "back_to_admin", "style": "danger"}]]})

    elif data == "upload_num":
        user_states[chat_id] = "wait_for_txt"
        temp_data[chat_id] = {}
        edit_message(chat_id, msg_id, render_body_text("📂 Please upload the numbers in a <b>.txt</b> file."), reply_markup={"inline_keyboard": [[{"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "back_to_admin", "style": "danger"}]]})

    elif data == "backup_menu":
        auto_on = bool(bot_settings.get("auto_backup_on", bool(os.environ.get("AUTO_BACKUP_CHAT_ID", "").strip())))
        auto_lbl = "Auto Backup: ON ✅" if auto_on else "Auto Backup: OFF"
        u_cnt = len(local_db_store.get("users", {}))
        t_bal = round(sum(float(v.get("balance", 0.0) or 0.0) for v in local_db_store.get("users", {}).values() if isinstance(v, dict)), 4)
        edit_message(chat_id, msg_id, render_body_text(
            f"💾 <b>BACKUP & RESTORE</b>\n\n"
            f"File: <code>{html.escape(DATA_FILE)}</code>\n"
            f"Users: <b>{u_cnt}</b> | Total Balance: <b>{t_bal}৳</b>\n\n"
            "Auto Backup চালু থাকলে প্রতি ৬ ঘণ্টায় ও বট বন্ধ/রিস্টার্টের সময় ব্যাকআপ ফাইল অটোমেটিক আপনার ইনবক্সে চলে যাবে।"
        ), reply_markup={"inline_keyboard": [
            [{"text": "Download Backup", "icon_custom_emoji_id": "5352597830089347330", "callback_data": "download_backup", "style": "success"}],
            [{"text": "Upload Backup", "icon_custom_emoji_id": "5353001161878182134", "callback_data": "upload_backup", "style": "primary"}],
            [{"text": auto_lbl, "callback_data": "toggle_auto_backup", "style": "success" if auto_on else "danger"}],
            [{"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "back_to_admin", "style": "danger"}]
        ]})

    elif data == "toggle_auto_backup":
        cur = bool(bot_settings.get("auto_backup_on", bool(os.environ.get("AUTO_BACKUP_CHAT_ID", "").strip())))
        bot_settings["auto_backup_on"] = not cur
        save_db()
        _sync_fs()
        new_on = bot_settings["auto_backup_on"]
        answer_callback(call["id"], "✅ Auto Backup ON!" if new_on else "⚠️ Auto Backup OFF", show_alert=True)
        u_cnt = len(local_db_store.get("users", {}))
        t_bal = round(sum(float(v.get("balance", 0.0) or 0.0) for v in local_db_store.get("users", {}).values() if isinstance(v, dict)), 4)
        edit_message(chat_id, msg_id, render_body_text(
            f"💾 <b>BACKUP & RESTORE</b>\n\n"
            f"File: <code>{html.escape(DATA_FILE)}</code>\n"
            f"Users: <b>{u_cnt}</b> | Total Balance: <b>{t_bal}৳</b>\n\n"
            "Auto Backup চালু থাকলে প্রতি ৬ ঘণ্টায় ও বট বন্ধ/রিস্টার্টের সময় ব্যাকআপ ফাইল অটোমেটিক আপনার ইনবক্সে চলে যাবে।"
        ), reply_markup={"inline_keyboard": [
            [{"text": "Download Backup", "icon_custom_emoji_id": "5352597830089347330", "callback_data": "download_backup", "style": "success"}],
            [{"text": "Upload Backup", "icon_custom_emoji_id": "5353001161878182134", "callback_data": "upload_backup", "style": "primary"}],
            [{"text": "Auto Backup: ON ✅" if new_on else "Auto Backup: OFF", "callback_data": "toggle_auto_backup", "style": "success" if new_on else "danger"}],
            [{"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "back_to_admin", "style": "danger"}]
        ]})

    elif data == "download_backup":
        try:
            send_document(chat_id, "bot_data.json", db.export_bytes())
            answer_callback(call["id"], "✅ Backup downloaded!")
        except Exception as exc:
            answer_callback(call["id"], f"❌ Backup failed: {exc}", show_alert=True)

    elif data == "upload_backup":
        user_states[chat_id] = "wait_for_backup_upload"
        edit_message(chat_id, msg_id, render_body_text(
            "📤 Send the <b>bot_data.json</b> file now.\n"
            "The current local data will be replaced after the file is validated."
        ), reply_markup={"inline_keyboard": [[{"text": "Cancel", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "backup_menu", "style": "danger"}]]})

    elif data == "delete_files":
        kb = []
        for b_id, b_data in number_batches.items():
            kb.append([{"text": f"{b_data['filename']} ({len(b_data['numbers'])})", "icon_custom_emoji_id": "5422557736330106570", "callback_data": f"del_b_{b_id}", "style": "danger"}])
        kb.append([{"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "back_to_admin", "style": "primary"}])
        txt = "🗑 Select a file to delete:" if len(kb) > 1 else f"{PEM['no']} No files found."
        edit_message(chat_id, msg_id, render_body_text(txt), reply_markup={"inline_keyboard": kb})

    elif data.startswith("del_b_"):
        b_id = data.split("del_b_")[1]
        if b_id in number_batches:
            del number_batches[b_id]
            save_db()
            answer_callback(call["id"], "✅ File deleted!", show_alert=True)
            handle_callback({"message": {"chat": {"id": chat_id}, "message_id": msg_id}, "data": "delete_files", "id": call["id"]})

    elif data == "show_used":
        kb = {"inline_keyboard": [[{"text": "Download TXT", "icon_custom_emoji_id": "5257969839313526622", "callback_data": "dl_used", "style": "primary"}], [{"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "back_to_admin", "style": "danger"}]]}
        edit_message(chat_id, msg_id, render_body_text(f"{PEM['ok']} <b>Total Used Numbers:</b> {len(used_numbers_list)}"), reply_markup=kb)

    elif data == "show_unused":
        unused_count = sum(len(b["numbers"]) for b in number_batches.values())
        kb = {"inline_keyboard": [[{"text": "Download TXT", "icon_custom_emoji_id": "5257969839313526622", "callback_data": "dl_unused", "style": "primary"}], [{"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "back_to_admin", "style": "danger"}]]}
        edit_message(chat_id, msg_id, render_body_text(f"{PEM['rocket']} <b>Total Unused Numbers:</b> {unused_count}"), reply_markup=kb)

    elif data == "dl_used":
        if not used_numbers_list:
            answer_callback(call["id"], "❌ No used numbers found!", show_alert=True)
            return
        content = "\n".join(used_numbers_list).encode('utf-8')
        send_document(chat_id, "used_numbers.txt", content)
        answer_callback(call["id"])

    elif data == "dl_unused":
        unused_list = [n["num"] for b in number_batches.values() for n in b["numbers"]]
        if not unused_list:
            answer_callback(call["id"], "❌ No unused numbers found!", show_alert=True)
            return
        content = "\n".join(unused_list).encode('utf-8')
        send_document(chat_id, "unused_numbers.txt", content)
        answer_callback(call["id"])

    elif data == "lb_main":
        txt = f"━━━━━━━━━━━━━━━\n《 {PEM['admin']} <b>LEADER BOARD MENU</b> 》\n━━━━━━━━━━━━━━━\n<i>Select a category to view the top performers or history.</i>\n━━━━━━━━━━━━━━━"
        kb = [
            [{"text": "Top Referrers", "icon_custom_emoji_id": "5420145051336485498", "callback_data": "lb_top_refs", "style": "primary"}],
            [{"text": "Top OTP Receivers", "icon_custom_emoji_id": "5353001161878182134", "callback_data": "lb_top_otps", "style": "primary"}],
            [{"text": "Withdrawal History", "icon_custom_emoji_id": "5348469219761626211", "callback_data": "lb_w_history", "style": "success"}],
            [{"text": "Back to Admin", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "back_to_admin", "style": "danger"}]
        ]
        edit_message(chat_id, msg_id, render_body_text(txt), reply_markup={"inline_keyboard": kb})

    elif data.startswith("lb_"):
        sub = data.replace("lb_", "")
        if sub == "w_history":
            if is_admin(chat_id):
                show_withdraw_history(chat_id, msg_id)
            return
        edit_message(chat_id, msg_id, render_body_text("⌛ <i>Fetching Data...</i>"))
        
        num_map = {"1": "1️⃣", "2": "2️⃣", "3": "3️⃣", "4": "4️⃣", "5": "5️⃣", "6": "6️⃣", "7": "7️⃣", "8": "8️⃣", "9": "9️⃣", "0": "0️⃣"}
        def get_p_num(n): return "".join([num_map.get(c, c) for c in str(n)])
        
        try:
            if sub == "top_refs":
                title, field, limit, icon = "TOP 5 REFERRERS", "total_refers", 5, PEM.get('user', '👥')
                users = db.collection('users').order_by(field, direction="DESCENDING").without(agent_owner_ids()).limit(limit).stream()
                res_txt = ""
                count = 1
                for u in users:
                    d = u.to_dict()
                    if d.get(field, 0) > 0:
                        p = "└" if count == limit else "├"
                        res_txt += f"{p} {get_p_num(count)} <a href='tg://user?id={u.id}'>{u.id}</a> ➔ <b>{d.get(field,0)}</b>\n"
                        count += 1
                if not res_txt: res_txt = "└ <i>No data found.</i>\n"

            elif sub == "top_otps":
                title, field, limit, icon = "TOP 5 OTP RECEIVERS", "total_otps", 5, PEM.get('msg', '📩')
                users = db.collection('users').order_by(field, direction="DESCENDING").without(agent_owner_ids()).limit(limit).stream()
                res_txt = ""
                count = 1
                for u in users:
                    d = u.to_dict()
                    if d.get(field, 0) > 0:
                        p = "└" if count == limit else "├"
                        res_txt += f"{p} {get_p_num(count)} <a href='tg://user?id={u.id}'>{u.id}</a> ➔ <b>{d.get(field,0)}</b>\n"
                        count += 1
                if not res_txt: res_txt = "└ <i>No data found.</i>\n"

            elif sub == "w_history":
                title, icon = "WITHDRAWAL HISTORY", PEM.get('money', '💸')
                ms = get_money_stats(10)
                res_txt = (f"✅ Paid: <b>{_fmt_money(ms['paid'])}৳</b> ({ms['paid_n']})\n"
                           f"⏳ Pending: <b>{_fmt_money(ms['pend'])}৳</b> ({ms['pend_n']})\n"
                           f"❌ Rejected: <b>{_fmt_money(ms['rej'])}৳</b> ({ms['rej_n']})\n"
                           f"━━━━━━━━━━━━━━━\n<b>LAST 10</b>\n")
                if not ms["rows"]:
                    res_txt += "└ <i>No history found.</i>\n"
                for n, d in enumerate(ms["rows"], 1):
                    s_ = str(d.get('status', 'pending')).lower()
                    stat_icon = PEM.get('ok', '✅') if s_ in ("approved", "success", "paid") else PEM.get('no', '❌') if s_ == "rejected" else "⏳"
                    uid = d.get('user_id', 'User')
                    when = str(d.get('timestamp', ''))[5:16].replace('T', ' ')
                    p = "└" if n == len(ms["rows"]) else "├"
                    res_txt += (f"{p} {get_p_num(n)} <a href='tg://user?id={uid}'>{uid}</a> ➔ <b>{_fmt_money(float(d.get('amount', 0) or 0))}৳</b> "
                                f"{stat_icon} {d.get('method', '')} <i>{when}</i>\n")

            final_msg = f"━━━━━━━━━━━━━━━\n{icon} <b>{title}</b>\n━━━━━━━━━━━━━━━\n{res_txt}━━━━━━━━━━━━━━━"
            kb = [[{"text": "Refresh", "icon_custom_emoji_id": "5420155432272438703", "callback_data": data, "style": "success"}, {"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "lb_main", "style": "danger"}]]
            edit_message(chat_id, msg_id, render_body_text(final_msg), reply_markup={"inline_keyboard": kb})

        except Exception as e:
            edit_message(chat_id, msg_id, render_body_text(f"❌ Error: {e}"), reply_markup={"inline_keyboard": [[{"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "lb_main", "style": "danger"}]]})

    elif data == "lb_main":
        txt = f"━━━━━━━━━━━━━━━\n《 {PEM['admin']} <b>LEADER BOARD MENU</b> 》\n━━━━━━━━━━━━━━━\n<i>Select a category to view the top performers or history.</i>\n━━━━━━━━━━━━━━━"
        kb = [
            [{"text": "Top Referrers", "icon_custom_emoji_id": "5420145051336485498", "callback_data": "lb_top_refs", "style": "primary"}],
            [{"text": "Top OTP Receivers", "icon_custom_emoji_id": "5353001161878182134", "callback_data": "lb_top_otps", "style": "primary"}],
            [{"text": "Withdrawal History", "icon_custom_emoji_id": "5348469219761626211", "callback_data": "lb_w_history", "style": "success"}],
            [{"text": "Back to Admin", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "back_to_admin", "style": "danger"}]
        ]
        edit_message(chat_id, msg_id, render_body_text(txt), reply_markup={"inline_keyboard": kb})

    elif data.startswith("lb_"):
        sub = data.replace("lb_", "")
        edit_message(chat_id, msg_id, render_body_text("⌛ <i>Fetching Data...</i>"))
        
        num_map = {"1": "1️⃣", "2": "2️⃣", "3": "3️⃣", "4": "4️⃣", "5": "5️⃣", "6": "6️⃣", "7": "7️⃣", "8": "8️⃣", "9": "9️⃣", "0": "0️⃣"}
        def get_p_num(n): return "".join([num_map.get(c, c) for c in str(n)])
        
        try:
            if sub == "top_refs":
                title, field, limit, icon = "TOP 5 REFERRERS", "total_refers", 5, PEM.get('user', '👥')
                users = db.collection('users').order_by(field, direction="DESCENDING").without(agent_owner_ids()).limit(limit).stream()
                res_txt = ""
                count = 1
                for u in users:
                    d = u.to_dict()
                    if d.get(field, 0) > 0:
                        p = "└" if count == limit else "├"
                        res_txt += f"{p} {get_p_num(count)} <a href='tg://user?id={u.id}'>{u.id}</a> ➔ <b>{d.get(field,0)}</b>\n"
                        count += 1
                if not res_txt: res_txt = "└ <i>No data found.</i>\n"

            elif sub == "top_otps":
                title, field, limit, icon = "TOP 5 OTP RECEIVERS", "total_otps", 5, PEM.get('msg', '📩')
                users = db.collection('users').order_by(field, direction="DESCENDING").without(agent_owner_ids()).limit(limit).stream()
                res_txt = ""
                count = 1
                for u in users:
                    d = u.to_dict()
                    if d.get(field, 0) > 0:
                        p = "└" if count == limit else "├"
                        res_txt += f"{p} {get_p_num(count)} <a href='tg://user?id={u.id}'>{u.id}</a> ➔ <b>{d.get(field,0)}</b>\n"
                        count += 1
                if not res_txt: res_txt = "└ <i>No data found.</i>\n"

            elif sub == "w_history":
                title, icon = "WITHDRAWAL HISTORY", PEM.get('money', '💸')
                ms = get_money_stats(10)
                res_txt = (f"✅ Paid: <b>{_fmt_money(ms['paid'])}৳</b> ({ms['paid_n']})\n"
                           f"⏳ Pending: <b>{_fmt_money(ms['pend'])}৳</b> ({ms['pend_n']})\n"
                           f"❌ Rejected: <b>{_fmt_money(ms['rej'])}৳</b> ({ms['rej_n']})\n"
                           f"━━━━━━━━━━━━━━━\n<b>LAST 10</b>\n")
                if not ms["rows"]:
                    res_txt += "└ <i>No history found.</i>\n"
                for n, d in enumerate(ms["rows"], 1):
                    s_ = str(d.get('status', 'pending')).lower()
                    stat_icon = PEM.get('ok', '✅') if s_ in ("approved", "success", "paid") else PEM.get('no', '❌') if s_ == "rejected" else "⏳"
                    uid = d.get('user_id', 'User')
                    when = str(d.get('timestamp', ''))[5:16].replace('T', ' ')
                    p = "└" if n == len(ms["rows"]) else "├"
                    res_txt += (f"{p} {get_p_num(n)} <a href='tg://user?id={uid}'>{uid}</a> ➔ <b>{_fmt_money(float(d.get('amount', 0) or 0))}৳</b> "
                                f"{stat_icon} {d.get('method', '')} <i>{when}</i>\n")

            final_msg = f"━━━━━━━━━━━━━━━\n{icon} <b>{title}</b>\n━━━━━━━━━━━━━━━\n{res_txt}━━━━━━━━━━━━━━━"
            kb = [[{"text": "Refresh", "icon_custom_emoji_id": "5420155432272438703", "callback_data": data, "style": "success"}, {"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "lb_main", "style": "danger"}]]
            edit_message(chat_id, msg_id, render_body_text(final_msg), reply_markup={"inline_keyboard": kb})

        except Exception as e:
            edit_message(chat_id, msg_id, render_body_text(f"❌ Error: {e}"), reply_markup={"inline_keyboard": [[{"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "lb_main", "style": "danger"}]]})

    elif data == "back_to_admin":
        if chat_id in user_states: del user_states[chat_id]
        edit_message(chat_id, msg_id, get_admin_text(), reply_markup=admin_panel_keyboard())
        
    elif data == "system_settings":
        edit_message(chat_id, msg_id, render_body_text(f"{PEM['gear']} <b>System Settings</b>\nManage advanced bot configurations below:"), reply_markup=system_settings_keyboard())

    elif data == "sl_control":
        edit_message(chat_id, msg_id, render_body_text(f"🌐 <b>SL Control Panel</b>\n\nTotal API Keys: {len(bot_settings.get('sl_keys', []))}\nSL numbers are used ONLY for SL ranges like <code>SLVN-ITA-1</code> (add them under SL Ranges)." + _sl_err_text()), reply_markup=sl_control_keyboard())

    elif data == "slr_main" and is_admin(chat_id):
        user_states.pop(chat_id, None)
        temp_data.pop(chat_id, None)
        edit_message(chat_id, msg_id, render_body_text(sl_ranges_text()), reply_markup=sl_ranges_keyboard())

    elif data == "slr_add" and is_admin(chat_id):
        user_states[chat_id] = "wait_sl_rng"
        temp_data[chat_id] = {"msg_id": msg_id}
        edit_message(chat_id, msg_id, render_body_text("📝 Send the SL Range name (e.g. SLVN-ITA-1):"), reply_markup=sl_rng_cancel_kb())

    elif data.startswith("slr_del_") and is_admin(chat_id):
        bot_settings.get("sl_ranges", {}).pop(data[len("slr_del_"):], None)
        save_db()
        edit_message(chat_id, msg_id, render_body_text(sl_ranges_text()), reply_markup=sl_ranges_keyboard())

    elif data == "add_sl_key":
        user_states[chat_id] = "wait_for_add_sl_key"
        temp_data[chat_id] = {"msg_id": msg_id}
        edit_message(chat_id, msg_id, render_body_text("📝 Send the new SL API Key:"), reply_markup={"inline_keyboard": [[{"text": "Cancel", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "sl_control", "style": "danger"}]]})

    elif data == "view_sl_keys":
        kb = []
        for idx, key in enumerate(bot_settings.get("sl_keys", [])):
            safe_name = key[:10] + "..." if len(key) > 10 else key
            kb.append([{"text": f"Delete {safe_name}", "icon_custom_emoji_id": "5420130255174145507", "callback_data": f"del_slk_{idx}", "style": "danger"}])
        kb.append([{"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "sl_control", "style": "primary"}])
        edit_message(chat_id, msg_id, render_body_text("🗑 <b>Select SL Key to Delete:</b>"), reply_markup={"inline_keyboard": kb})

    elif data.startswith("del_slk_"):
        idx = int(data.split("_")[2])
        if 0 <= idx < len(bot_settings.get("sl_keys", [])):
            del bot_settings["sl_keys"][idx]
            save_db()
            answer_callback(call["id"], "✅ SL Key Deleted!", show_alert=True)
            handle_callback({"message": {"chat": {"id": chat_id}, "message_id": msg_id}, "data": "view_sl_keys", "id": call["id"]})

    elif data == "mk_control" and is_admin(chat_id):
        edit_message(chat_id, msg_id, render_body_text(f"🌐 <b>MK Control Panel (API v3)</b>\n\nTotal API Keys: {len(bot_settings.get('mk_keys', []))}\nMK numbers are used ONLY when the API range starts with <code>RC-</code> (example <code>RC-23276345</code>).\nEndpoints: <code>/whoami</code>, <code>/access_list</code>, <code>/radar</code>, <code>/getnum/number</code>, <code>/check/status</code>." + _mk_err_text()), reply_markup=mk_control_keyboard())

    elif data == "test_mk_key" and is_admin(chat_id):
        keys = _keys_now("mk")
        if not keys:
            answer_callback(call["id"], "❌ No MK API key added!", show_alert=True)
            edit_message(chat_id, msg_id, render_body_text("🌐 <b>MK Key Check (/whoami)</b>\n\n❌ No MK API key added."), reply_markup=mk_control_keyboard())
        else:
            lines = []
            for idx, k in enumerate(keys[:5], 1):
                safe_k = k[:8] + "..." if len(k) > 8 else k
                info = _mk_whoami(key=k)
                if isinstance(info, dict):
                    user = info.get("user") if isinstance(info.get("user"), dict) else (info.get("account") if isinstance(info.get("account"), dict) else info)
                    uname = html.escape(str(user.get("full_name") or user.get("username") or user.get("name") or user.get("email") or "active"))
                    stat = html.escape(str(user.get("api_access") or info.get("status") or user.get("status") or "active"))
                    bal = user.get("balance")
                    bal_txt = f" | Bal: <code>{bal}</code>" if bal is not None else ""
                    rl = info.get("rate_limit")
                    if isinstance(rl, dict):
                        rlim = html.escape(f"{rl.get('remaining', '?')}/{rl.get('limit_per_minute', '?')}/min")
                    else:
                        rlim = html.escape(str(rl or user.get("rate_limit") or "ok"))
                    act = info.get("activity") if isinstance(info.get("activity"), dict) else {}
                    otp_tot = act.get("total_otps_received")
                    act_txt = f" | OTPs: <code>{otp_tot}</code>" if otp_tot is not None else ""
                    lines.append(f"{idx}. <code>{html.escape(safe_k)}</code> ✅ <b>{stat}</b>\n   Account: <code>{uname}</code>{bal_txt}\n   Rate limit: <code>{rlim}</code>{act_txt}")
                else:
                    err_msg = html.escape(str(MK_LAST_ERROR.get("msg") or "invalid or unreachable"))
                    lines.append(f"{idx}. <code>{html.escape(safe_k)}</code> ❌ <code>{err_msg}</code>")
            edit_message(chat_id, msg_id, render_body_text("🌐 <b>MK Key Check (/whoami)</b>\n\n" + "\n\n".join(lines)), reply_markup=mk_control_keyboard())

    elif data == "add_mk_key" and is_admin(chat_id):
        user_states[chat_id] = "wait_for_add_mk_key"
        temp_data[chat_id] = {"msg_id": msg_id}
        edit_message(chat_id, msg_id, render_body_text("📝 Send the new MK Network API Key:"), reply_markup={"inline_keyboard": [[{"text": "Cancel", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "mk_control", "style": "danger"}]]})

    elif data == "view_mk_keys" and is_admin(chat_id):
        kb = []
        for idx, key in enumerate(bot_settings.get("mk_keys", [])):
            safe_name = key[:10] + "..." if len(key) > 10 else key
            kb.append([{"text": f"Delete {safe_name}", "icon_custom_emoji_id": "5420130255174145507", "callback_data": f"del_mkk_{idx}", "style": "danger"}])
        kb.append([{"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "mk_control", "style": "primary"}])
        edit_message(chat_id, msg_id, render_body_text("🗑 <b>Select MK Key to Delete:</b>"), reply_markup={"inline_keyboard": kb})

    elif data.startswith("del_mkk_") and is_admin(chat_id):
        idx = int(data.split("_")[2])
        if 0 <= idx < len(bot_settings.get("mk_keys", [])):
            del bot_settings["mk_keys"][idx]
            save_db()
            answer_callback(call["id"], "✅ MK Key Deleted!", show_alert=True)
            handle_callback({"message": {"chat": {"id": chat_id}, "message_id": msg_id}, "data": "view_mk_keys", "id": call["id"]})

    elif data == "toggle_stex_mode" and is_admin(chat_id):
        current = _is_stex_console_only()
        bot_settings["stex_console_only"] = not current
        save_db()
        new_mode = "Console Only 🛑" if bot_settings["stex_console_only"] else "Number Fetching (ACTIVE ✅)"
        answer_callback(call["id"], f"✅ Stex Mode: {new_mode}", show_alert=True)
        handle_callback({"message": {"chat": {"id": chat_id}, "message_id": msg_id}, "data": "stex_control", "id": call["id"]})

    elif data == "test_stex_keys" and is_admin(chat_id):
        keys = _keys_now("stex")
        if not keys:
            answer_callback(call["id"], "❌ No Stex API key added!", show_alert=True)
            edit_message(chat_id, msg_id, render_body_text("🌐 <b>Stex Key Check</b>\n\n❌ No Stex API key added."), reply_markup=stex_control_keyboard())
        else:
            lines = []
            for idx, k in enumerate(keys[:5], 1):
                safe_k = k[:8] + "..." if len(k) > 8 else k
                try:
                    r = stex_http.get(f"{STEX_BASE_URL}/liveaccess", headers={"mauthapi": k}, timeout=(4, 8))
                    rd = r.json()
                    code = (rd.get("meta") or {}).get("code")
                    if code == 200:
                        srv_count = len(rd.get("data", {}).get("services", []))
                        lines.append(f"{idx}. <code>{html.escape(safe_k)}</code> ✅ <b>Active</b>\n   Services: <code>{srv_count}</code>")
                    else:
                        msg = html.escape((rd.get("meta") or {}).get("message") or str(rd)[:80])
                        lines.append(f"{idx}. <code>{html.escape(safe_k)}</code> ❌ <code>{msg}</code>")
                except Exception as ex:
                    lines.append(f"{idx}. <code>{html.escape(safe_k)}</code> ❌ <code>{html.escape(str(ex)[:80])}</code>")
            edit_message(chat_id, msg_id, render_body_text("🌐 <b>Stex Key Check</b>\n\n" + "\n\n".join(lines)), reply_markup=stex_control_keyboard())

    elif data == "stex_control":
        is_console = _is_stex_console_only()
        mode_txt = "Console & Range Viewer ONLY (no numbers/OTP fetched from Stex)" if is_console else "Console + Number Fetching (ACTIVE ✅)"
        edit_message(chat_id, msg_id, render_body_text(f"🌐 <b>StexSMS Control Panel</b>\n\nTotal API Keys: {len(bot_settings.get('stex_keys', []))}\nMode: <code>{mode_txt}</code>\nManage your StexSMS API Keys below:{_stex_err_text()}"), reply_markup=stex_control_keyboard())

    elif data == "add_stex_key":
        user_states[chat_id] = "wait_for_add_stex_key"
        temp_data[chat_id] = {"msg_id": msg_id}
        edit_message(chat_id, msg_id, render_body_text("📝 Send the new StexSMS API Key (e.g. nxa_...):"), reply_markup={"inline_keyboard": [[{"text": "Cancel", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "stex_control", "style": "danger"}]]})

    elif data == "view_stex_keys":
        kb = []
        for idx, key in enumerate(bot_settings.get("stex_keys", [])):
            safe_name = key[:10] + "..." if len(key)>10 else key
            kb.append([{"text": f"Delete {safe_name}", "icon_custom_emoji_id": "5420130255174145507", "callback_data": f"del_nxa_{idx}", "style": "danger"}])
        kb.append([{"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "stex_control", "style": "primary"}])
        edit_message(chat_id, msg_id, render_body_text("🗑 <b>Select StexSMS Key to Delete:</b>"), reply_markup={"inline_keyboard": kb})

    elif data.startswith("del_nxa_"):
        idx = int(data.split("_")[2])
        if 0 <= idx < len(bot_settings.get("stex_keys", [])):
            del bot_settings["stex_keys"][idx]
            save_db()
            answer_callback(call["id"], "✅ StexSMS Key Deleted!", show_alert=True)
            handle_callback({"message": {"chat": {"id": chat_id}, "message_id": msg_id}, "data": "view_stex_keys", "id": call["id"]})

    elif data == "manage_stex_srv":
        kb = []
        srvs = bot_settings.get("stex_services", {})
        apps_db = bot_settings.get("premium_apps", {})
        for srv in srvs:
            emoji_id = "5257969839313526622"
            for app_key, app_data in apps_db.items():
                if srv.upper() == app_key or srv.upper() in app_key or app_key in srv.upper():
                    if "id" in app_data:
                        emoji_id = app_data["id"]
                        break
            kb.append([{"text": f"{srv}", "icon_custom_emoji_id": emoji_id, "callback_data": _cbd(f"nx_srv_{srv}"), "style": "primary"}])
        kb.append([{"text": "Add New Service", "icon_custom_emoji_id": "5420323438508155202", "callback_data": "nx_add_srv", "style": "success"}])
        kb.append([{"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "stex_control", "style": "danger"}])
        edit_message(chat_id, msg_id, render_body_text("📦 <b>StexSMS Services Manager</b>\nManage your API-based dynamic services below:"), reply_markup={"inline_keyboard": kb})

    elif data == "nx_add_srv":
        user_states[chat_id] = "wait_nx_srv_name"
        temp_data[chat_id] = {"msg_id": msg_id}
        edit_message(chat_id, msg_id, render_body_text("📝 Enter Service Name (e.g. TELEGRAM):"), reply_markup=get_cancel_kb())

    elif data.startswith("nx_srv_"):
        srv = data.replace("nx_srv_", "")
        kb = []
        countries = bot_settings["stex_services"].get(srv, {})
        for c in countries:
            _, emoji_id = get_country_flag_info(c)
            emoji_id = emoji_id or "5780471598922337683"
            kb.append([{"text": f"{c} ({len(countries[c])} Ranges)", "icon_custom_emoji_id": emoji_id, "callback_data": _cbd(f"nx_cnt_{srv}_{c}"), "style": "primary"}])
        kb.append([{"text": "Add Country", "icon_custom_emoji_id": "5420323438508155202", "callback_data": _cbd(f"nx_add_cnt_{srv}"), "style": "success"}])
        kb.append([{"text": "Delete Service", "icon_custom_emoji_id": "5422557736330106570", "callback_data": _cbd(f"nx_del_srv_{srv}"), "style": "danger"}])
        kb.append([{"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "manage_stex_srv", "style": "primary"}])
        edit_message(chat_id, msg_id, render_body_text(f"📂 <b>Service: {srv}</b>\nManage countries for this service:"), reply_markup={"inline_keyboard": kb})

    elif data.startswith("nx_add_cnt_"):
        srv = data.replace("nx_add_cnt_", "")
        user_states[chat_id] = "wait_nx_cnt_name"
        temp_data[chat_id] = {"msg_id": msg_id, "srv": srv}
        edit_message(chat_id, msg_id, render_body_text(f"{PEM['world']} Enter Country Name for <b>{srv}</b> (e.g. BD, INDIA):"), reply_markup=get_cancel_kb())

    elif data.startswith("nx_cnt_"):
        srv, cnt = _nx_split(data[len("nx_cnt_"):])
        ranges = bot_settings["stex_services"].get(srv, {}).get(cnt, [])
        current_rate = bot_settings.get("stex_service_rates", {}).get(srv, {}).get(cnt, bot_settings.get("otp_reward", 0.0))
        
        kb = []
        row = []
        for r in ranges:
            row.append({"text": f"Delete {r}", "icon_custom_emoji_id": "5420130255174145507", "callback_data": _cbd(f"nx_dr_{srv}_{cnt}_{r}"), "style": "danger"})
            if len(row) == 2:
                kb.append(row)
                row = []
        if row: kb.append(row)
        
        kb.append([{"text": "Add Range", "icon_custom_emoji_id": "5420323438508155202", "callback_data": _cbd(f"nx_addr_{srv}_{cnt}"), "style": "success"}])
        kb.append([{"text": f"Set Rate ({current_rate} TK/OTP)", "icon_custom_emoji_id": "5190576863226933563", "callback_data": _cbd(f"nx_setrate_{srv}_{cnt}"), "style": "primary"}])
        kb.append([{"text": "Delete Entire Country", "icon_custom_emoji_id": "5422557736330106570", "callback_data": _cbd(f"nx_del_cnt_{srv}_{cnt}"), "style": "danger"}])
        kb.append([{"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": _cbd(f"nx_srv_{srv}"), "style": "primary"}])
        
        txt = f"📍 <b>Service: {srv} | Country: {cnt}</b>\n\n<b>Total Ranges:</b> {len(ranges)}\n💰 <b>OTP Rate:</b> {current_rate} TK/OTP\n<i>Click on a range below to delete it, or add a new one.</i>"
        edit_message(chat_id, msg_id, render_body_text(txt), reply_markup={"inline_keyboard": kb})

    elif data.startswith("nx_setrate_"):
        srv, cnt = _nx_split(data[len("nx_setrate_"):])
        user_states[chat_id] = "wait_nx_cnt_rate"
        temp_data[chat_id] = {"msg_id": msg_id, "srv": srv, "cnt": cnt}
        edit_message(chat_id, msg_id, render_body_text(f"{PEM['money']} Enter new OTP Rate for <b>{cnt}</b> (e.g. 0.5):"), reply_markup={"inline_keyboard": [[{"text": "Cancel", "icon_custom_emoji_id": "5267490665117275176", "callback_data": _cbd(f"nx_cnt_{srv}_{cnt}"), "style": "danger"}]]})

    elif data.startswith("nx_addr_"):
        srv, cnt = _nx_split(data[len("nx_addr_"):])
        user_states[chat_id] = "wait_nx_addr"
        temp_data[chat_id] = {"msg_id": msg_id, "srv": srv, "cnt": cnt}
        edit_message(chat_id, msg_id, render_body_text(f"📝 Send the new Range for <b>{cnt}</b> (e.g. 88017 or RC-23276345):"), reply_markup={"inline_keyboard": [[{"text": "Cancel", "icon_custom_emoji_id": "5267490665117275176", "callback_data": _cbd(f"nx_cnt_{srv}_{cnt}"), "style": "danger"}]]})

    elif data.startswith("nx_dr_"):
        _rest, rng = data[len("nx_dr_"):].rsplit("_", 1)
        srv, cnt = _nx_split(_rest)
        if rng in bot_settings["stex_services"].get(srv, {}).get(cnt, []):
            bot_settings["stex_services"][srv][cnt].remove(rng)
            save_db()
            answer_callback(call["id"], f"✅ Range {rng} deleted!", show_alert=True)
        handle_callback({"message": {"chat": {"id": chat_id}, "message_id": msg_id}, "data": f"nx_cnt_{srv}_{cnt}", "id": call["id"]})

    elif data.startswith("nx_del_srv_"):
        srv = data.replace("nx_del_srv_", "")
        if srv in bot_settings["stex_services"]: del bot_settings["stex_services"][srv]
        if srv in bot_settings.get("stex_service_rates", {}): del bot_settings["stex_service_rates"][srv]
        save_db()
        handle_callback({"message": {"chat": {"id": chat_id}, "message_id": msg_id}, "data": "manage_stex_srv", "id": call["id"]})

    elif data.startswith("nx_del_cnt_"):
        srv, cnt = _nx_split(data[len("nx_del_cnt_"):])
        if cnt in bot_settings["stex_services"].get(srv, {}): del bot_settings["stex_services"][srv][cnt]
        if cnt in bot_settings.get("stex_service_rates", {}).get(srv, {}): del bot_settings["stex_service_rates"][srv][cnt]
        save_db()
        handle_callback({"message": {"chat": {"id": chat_id}, "message_id": msg_id}, "data": f"nx_srv_{srv}", "id": call["id"]})

    elif data == "iva_main":
        user_states.pop(chat_id, None); temp_data.pop(chat_id, None)
        edit_message(chat_id, msg_id, ivas_control_text(), reply_markup=ivas_control_keyboard())

    elif data == "iva_rate":
        user_states[chat_id] = "wait_iva_rate"
        temp_data[chat_id] = {"msg_id": msg_id}
        edit_message(chat_id, msg_id, render_body_text(f"{PEM['money']} Send the IVAS OTP rate in TK (current: {bot_settings.get('ivas_rate', 0.0)}):"), reply_markup={"inline_keyboard": [[{"text": "Cancel", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "iva_main", "style": "danger"}]]})

    elif data == "iva_upload":
        user_states[chat_id] = "wait_for_txt"
        temp_data[chat_id] = {"provider": "ivas"}
        edit_message(chat_id, msg_id, render_body_text("📂 Please upload the <b>IVAS numbers</b> in a <b>.txt</b> file."), reply_markup={"inline_keyboard": [[{"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "iva_main", "style": "primary"}]]})

    elif data == "iva_newkey":
        bot_settings["ivas_key"] = secrets.token_hex(12)
        save_db()
        answer_callback(call["id"], "✅ New key created. Update IVMS_bot.py with it.", show_alert=True)
        edit_message(chat_id, msg_id, ivas_control_text(), reply_markup=ivas_control_keyboard())

    elif data == "nxr_main":
        user_states.pop(chat_id, None); temp_data.pop(chat_id, None)
        edit_message(chat_id, msg_id, nexor_control_text(), reply_markup=nexor_control_keyboard())

    elif data == "nxr_addkey":
        user_states[chat_id] = "wait_nxr_key"
        temp_data[chat_id] = {"msg_id": msg_id}
        edit_message(chat_id, msg_id, render_body_text("📝 Send the Nexor API Key:"), reply_markup={"inline_keyboard": [[{"text": "Cancel", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "nxr_main", "style": "danger"}]]})

    elif data == "nxr_keys":
        kb = []
        for idx, key in enumerate(bot_settings.get("nexor_keys", [])):
            kb.append([{"text": f"Delete {key[:10]}...", "icon_custom_emoji_id": "5420130255174145507", "callback_data": f"nxr_kdel_{idx}", "style": "danger"}])
        kb.append([{"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "nxr_main", "style": "primary"}])
        edit_message(chat_id, msg_id, render_body_text("🗑 <b>Select Nexor Key to Delete:</b>"), reply_markup={"inline_keyboard": kb})

    elif data.startswith("nxr_kdel_"):
        idx = int(data.split("_")[2])
        if 0 <= idx < len(bot_settings.get("nexor_keys", [])):
            del bot_settings["nexor_keys"][idx]
            save_db()
            answer_callback(call["id"], "✅ Nexor Key Deleted!", show_alert=True)
        handle_callback({"message": {"chat": {"id": chat_id}, "message_id": msg_id}, "data": "nxr_keys", "id": call["id"]})

    elif data == "nxr_rate":
        user_states[chat_id] = "wait_nxr_rate"
        temp_data[chat_id] = {"msg_id": msg_id}
        edit_message(chat_id, msg_id, render_body_text(f"{PEM['money']} Send the Nexor OTP rate in TK (current: {bot_settings.get('nexor_rate', 0.0)}):"), reply_markup={"inline_keyboard": [[{"text": "Cancel", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "nxr_main", "style": "danger"}]]})

    elif data == "nxr_upload":
        user_states[chat_id] = "wait_for_txt"
        temp_data[chat_id] = {"provider": "nexor"}
        edit_message(chat_id, msg_id, render_body_text("📂 Please upload the <b>Nexor numbers</b> in a <b>.txt</b> file."), reply_markup={"inline_keyboard": [[{"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "nxr_main", "style": "danger"}]]})

    elif data == "nxr_noop":
        edit_message(chat_id, msg_id, nexor_noop_text(), reply_markup=nexor_noop_keyboard())

    elif data == "nxr_noop_dl":
        rows = nexor_noop_list()
        if not rows:
            answer_callback(call["id"], "❌ No numbers found!", show_alert=True)
        else:
            send_document(chat_id, "nexor_no_otp_numbers.txt", "\n".join(m["num"] for _, m in rows))

    elif data == "nxr_noop_readd":
        rows = nexor_noop_list()
        if not rows:
            answer_callback(call["id"], "❌ No numbers found!", show_alert=True)
        else:
            groups = {}
            for d, m in rows:
                groups.setdefault((m.get("service") or "NEXOR", m.get("country") or "UNKNOWN"), []).append(m["num"])
            for (srv, cnt), nums in groups.items():
                number_batches[str(uuid.uuid4())[:8]] = {
                    "filename": "nexor_readded.txt", "service": srv, "country": cnt,
                    "rate": float(bot_settings.get("nexor_rate", 0.0)), "provider": "nexor",
                    "numbers": [{"num": n, "shares": 0, "used_by": []} for n in nums]}
                total_uploaded_stats += len(nums)
            for d, _ in rows:
                nexor_log.pop(d, None)
            save_db()
            answer_callback(call["id"], f"✅ {len(rows)} numbers re-added to Nexor stock!", show_alert=True)
        edit_message(chat_id, msg_id, nexor_noop_text(), reply_markup=nexor_noop_keyboard())

    elif data == "nxr_noop_clear":
        for d, _ in nexor_noop_list():
            nexor_log.pop(d, None)
        save_db()
        edit_message(chat_id, msg_id, nexor_noop_text(), reply_markup=nexor_noop_keyboard())

    elif data == "nxr_grp":
        user_states.pop(chat_id, None); temp_data.pop(chat_id, None)
        edit_message(chat_id, msg_id, api_groups_text(), reply_markup=api_groups_keyboard())

    elif data == "nxr_gadd":
        user_states[chat_id] = "wait_nxr_group"
        temp_data[chat_id] = {"msg_id": msg_id}
        edit_message(chat_id, msg_id, render_body_text("📝 Send the Group ID (-100...) or @username:"), reply_markup={"inline_keyboard": [[{"text": "Cancel", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "nxr_grp", "style": "danger"}]]})

    elif data.startswith("nxr_gdel_"):
        idx = int(data.split("_")[2])
        if 0 <= idx < len(bot_settings.get("api_groups", [])):
            del bot_settings["api_groups"][idx]
            save_db()
        edit_message(chat_id, msg_id, api_groups_text(), reply_markup=api_groups_keyboard())

    elif data == "manage_fj":
        edit_message(chat_id, msg_id, render_body_text(f"{PEM['link']} <b>FORCE JOIN SYSTEM</b>\nManage channels below:"), reply_markup=fj_settings_keyboard())

    elif data == "toggle_fj":
        bot_settings["fj_on"] = not bot_settings["fj_on"]
        save_db()
        edit_message(chat_id, msg_id, render_body_text(f"{PEM['link']} <b>FORCE JOIN SYSTEM</b>\nManage channels below:"), reply_markup=fj_settings_keyboard())

    elif data == "add_fj":
        user_states[chat_id] = "wait_for_add_fj"
        temp_data[chat_id] = {"msg_id": msg_id}
        edit_message(chat_id, msg_id, render_body_text("📝 Send Channel Username or Invite Link:\n<i>(Note: For private channels, use the numeric ID like -100...)</i>"), reply_markup={"inline_keyboard": [[{"text": "Cancel", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "manage_fj", "style": "danger"}]]})

    elif data.startswith("del_fj_"):
        idx = int(data.split("_")[2])
        if 0 <= idx < len(bot_settings["fj_channels"]):
            del bot_settings["fj_channels"][idx]
            save_db()
            answer_callback(call["id"], "✅ Channel deleted!", show_alert=True)
            edit_message(chat_id, msg_id, render_body_text(f"{PEM['link']} <b>FORCE JOIN SYSTEM</b>\nManage channels below:"), reply_markup=fj_settings_keyboard())

    elif data == "manage_admins":
        edit_message(chat_id, msg_id, render_body_text(f"{PEM['user']} <b>ADMIN MANAGEMENT</b>\nManage your bot admins below:"), reply_markup=admin_settings_keyboard())

    elif data == "add_adm":
        user_states[chat_id] = "wait_for_add_adm"
        temp_data[chat_id] = {"msg_id": msg_id}
        edit_message(chat_id, msg_id, render_body_text("📝 Send the User ID of the new Admin:"), reply_markup={"inline_keyboard": [[{"text": "Cancel", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "manage_admins", "style": "danger"}]]})

    elif data.startswith("del_adm_"):
        idx = int(data.split("_")[2])
        if 0 <= idx < len(bot_settings["admins"]):
            del bot_settings["admins"][idx]
            save_db()
            answer_callback(call["id"], "✅ Admin deleted!", show_alert=True)
            edit_message(chat_id, msg_id, render_body_text(f"{PEM['user']} <b>ADMIN MANAGEMENT</b>\nManage your bot admins below:"), reply_markup=admin_settings_keyboard())

    elif data == "add_rg":
        user_states[chat_id] = "wait_for_add_rg_id"
        temp_data[chat_id] = {"msg_id": msg_id}
        edit_message(chat_id, msg_id, render_body_text("📝 Send the <b>Range Group</b> ID/Username (provider console + full OTP cards will be sent here):"), reply_markup={"inline_keyboard": [[{"text": "Cancel", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "manage_otp_groups", "style": "danger"}]]})

    elif data.startswith("manage_rg_"):
        idx = int(data.split("_")[2])
        if 0 <= idx < len(bot_settings.get("range_groups", [])):
            edit_message(chat_id, msg_id, render_body_text(f"🛡 <b>Range Group:</b> {bot_settings['range_groups'][idx]['chat_id']}"), reply_markup=specific_rg_group_keyboard(idx))

    elif data.startswith("rgcty_"):
        idx = int(data.split("_")[1])
        if 0 <= idx < len(bot_settings.get("range_groups", [])):
            rg = bot_settings["range_groups"][idx]
            rg["show_country"] = not rg.get("show_country", False)
            save_db()
            edit_message(chat_id, msg_id, render_body_text(f"🛡 <b>Range Group:</b> {rg['chat_id']}"), reply_markup=specific_rg_group_keyboard(idx))

    elif data.startswith("del_rg_"):
        idx = int(data.split("_")[2])
        if 0 <= idx < len(bot_settings.get("range_groups", [])):
            del bot_settings["range_groups"][idx]
            save_db()
            answer_callback(call["id"], "✅ Range group deleted!", show_alert=True)
            edit_message(chat_id, msg_id, render_body_text("🛡 <b>OTP GROUP MANAGEMENT</b>\nManage settings below:"), reply_markup=otp_groups_list_keyboard())

    elif data == "manage_otp_groups":
        edit_message(chat_id, msg_id, render_body_text("🛡 <b>OTP GROUP MANAGEMENT</b>\nManage settings below:"), reply_markup=otp_groups_list_keyboard())

    elif data == "add_fw":
        user_states[chat_id] = "wait_for_add_fw_id"
        temp_data[chat_id] = {"msg_id": msg_id}
        edit_message(chat_id, msg_id, render_body_text("📝 Send the Group ID/Username to forward messages to:"), reply_markup={"inline_keyboard": [[{"text": "Cancel", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "manage_otp_groups", "style": "danger"}]]})

    elif data.startswith("manage_fw_"):
        idx = int(data.split("_")[2])
        if 0 <= idx < len(bot_settings["fw_groups"]):
            grp_id = bot_settings["fw_groups"][idx]["chat_id"]
            edit_message(chat_id, msg_id, render_body_text(f"🛡 <b>Manage Group:</b> {grp_id}"), reply_markup=specific_fw_group_keyboard(idx))

    elif data.startswith("add_fwbtn_"):
        idx = int(data.split("_")[2])
        user_states[chat_id] = "wait_for_add_fw_btn"
        temp_data[chat_id] = {"msg_id": msg_id, "fw_idx": idx}
        edit_message(chat_id, msg_id, render_body_text("📝 Send Custom Inline Button format:\n<code>Button Text - https://link.com</code>"), reply_markup={"inline_keyboard": [[{"text": "Cancel", "icon_custom_emoji_id": "5267490665117275176", "callback_data": f"manage_fw_{idx}", "style": "danger"}]]})

    elif data.startswith("del_fwbtn_"):
        parts = data.split("_")
        idx, b_idx = int(parts[2]), int(parts[3])
        if 0 <= idx < len(bot_settings["fw_groups"]):
            if 0 <= b_idx < len(bot_settings["fw_groups"][idx]["buttons"]):
                del bot_settings["fw_groups"][idx]["buttons"][b_idx]
                save_db()
                answer_callback(call["id"], "✅ Button deleted!", show_alert=True)
                edit_message(chat_id, msg_id, render_body_text(f"🛡 <b>Manage Group:</b> {bot_settings['fw_groups'][idx]['chat_id']}"), reply_markup=specific_fw_group_keyboard(idx))

    elif data.startswith("del_fw_"):
        idx = int(data.split("_")[2])
        if 0 <= idx < len(bot_settings["fw_groups"]):
            del bot_settings["fw_groups"][idx]
            save_db()
            answer_callback(call["id"], "✅ Group deleted!", show_alert=True)
            edit_message(chat_id, msg_id, render_body_text("🛡 <b>OTP GROUP MANAGEMENT</b>\nManage settings below:"), reply_markup=otp_groups_list_keyboard())

    elif data == "edit_otp_link":
        user_states[chat_id] = "wait_for_otp_link"
        temp_data[chat_id] = {"msg_id": msg_id}
        edit_message(chat_id, msg_id, render_body_text("📝 Send the new OTP Group Link:"), reply_markup={"inline_keyboard": [[{"text": "Cancel", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "manage_otp_groups", "style": "danger"}]]})

    elif data == "TGZ_control":
        if chat_id in user_states: del user_states[chat_id]
        edit_message(chat_id, msg_id, render_body_text("🕹 <b>TGZ CONTROL PANEL</b>"), reply_markup=TGZ_control_keyboard())

    elif data == "TGZ_rate_mode":
        bot_settings["rate_global"] = not bot_settings.get("rate_global", True)
        save_db()
        answer_callback(call["id"], "✅ GLOBAL: OTP REWARD সব জায়গায়" if bot_settings["rate_global"] else "✅ PER COUNTRY: আলাদা রেট চালু", show_alert=True)
        edit_message(chat_id, msg_id, render_body_text("🕹 <b>TGZ CONTROL PANEL</b>"), reply_markup=TGZ_control_keyboard())

    elif data == "TGZ_toggle_w":
        bot_settings["withdraw_on"] = not bot_settings["withdraw_on"]
        save_db()
        edit_message(chat_id, msg_id, render_body_text("🕹 <b>TGZ CONTROL PANEL</b>"), reply_markup=TGZ_control_keyboard())

    elif data == "manage_w_methods":
        edit_message(chat_id, msg_id, render_body_text("💳 <b>WITHDRAWAL METHODS</b>\n\nManage your withdrawal methods below:"), reply_markup=w_methods_keyboard())

    elif data == "add_wm":
        user_states[chat_id] = "wait_for_add_wm"
        temp_data[chat_id] = {"msg_id": msg_id}
        edit_message(chat_id, msg_id, render_body_text("📝 Send the name of the new Withdrawal Method:"), reply_markup={"inline_keyboard": [[{"text": "Cancel", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "manage_w_methods", "style": "danger"}]]})

    elif data.startswith("del_wm_"):
        idx = int(data.split("_")[2])
        if 0 <= idx < len(bot_settings["w_methods"]):
            del bot_settings["w_methods"][idx]
            save_db()
            answer_callback(call["id"], "✅ Method deleted!", show_alert=True)
            edit_message(chat_id, msg_id, render_body_text("💳 <b>WITHDRAWAL METHODS</b>\n\nManage your withdrawal methods below:"), reply_markup=w_methods_keyboard())

    elif data.startswith("TGZ_"):
        key = data.replace("TGZ_", "")
        key_map = {"min_w": "min_withdraw", "otp_r": "otp_reward", "ref_r": "refer_reward", "ref_comm": "ref_commission", "cool": "cooldown", "num_req": "num_req", "num_share": "num_share", "sup_link": "support_link", "w_group": "w_group", "api_url": "api_base_url"}
        if key in key_map:
            temp_data[chat_id] = {"msg_id": msg_id, "key": key_map[key]}
            user_states[chat_id] = "set_TGZ"
            cancel_kb = {"inline_keyboard": [[{"text": "Cancel", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "cancel_TGZ_edit", "style": "danger"}]]}
            prompt = f"📝 Please send the new value for <code>{key_map[key]}</code>:"
            edit_message(chat_id, msg_id, render_body_text(prompt), reply_markup=cancel_kb)
            answer_callback(call["id"])

    elif data == "back_to_services":
        local_srvs = set([b["service"] for b in number_batches.values() if b["numbers"]])
        stex_srvs = set(bot_settings.get("stex_services", {}).keys())
        all_services = local_srvs.union(stex_srvs)
        
        if not all_services:
            answer_callback(call["id"], "❌ No numbers or services available!", show_alert=True)
            return
            
        c_msg = bot_settings["custom_messages"].get("get_number", {})
        txt = render_body_text(c_msg.get("text", f"{PEM['pin']} Select Service"))
        
        apps_db = bot_settings.get("premium_apps", {})
        kb = []
        for s in all_services:
            emoji_id = "5352694861990501856" 
            for app_key, app_data in apps_db.items():
                if s.upper() == app_key or s.upper() in app_key or app_key in s.upper():
                    if "id" in app_data:
                        emoji_id = app_data["id"]
                        break
            kb.append([{"text": f"{s}", "icon_custom_emoji_id": emoji_id, "callback_data": f"g_s_{s}", "style": "primary"}])
        
        for b in c_msg.get("buttons", []): 
            b_copy = b.copy()
            if "style" not in b_copy: b_copy["style"] = "primary"
            kb.append([b_copy])
        kb.append([{"text": "Close", "icon_custom_emoji_id": "5420130255174145507", "callback_data": "close_msg", "style": "danger"}])
        
        edit_message(chat_id, msg_id, txt, reply_markup={"inline_keyboard": kb})

    elif data.startswith("g_s_"):
        service = data.split("g_s_")[1]
        local_cnts = set([b["country"] for b in number_batches.values() if b["service"] == service and b["numbers"]])
        stex_cnts = set(bot_settings.get("stex_services", {}).get(service, {}).keys())
        all_countries = local_cnts.union(stex_cnts)
        
        c_msg = bot_settings["custom_messages"].get("select_country", {})
        raw_txt = c_msg.get("text", "📌 Select a country for {service}:").replace("{service}", service)
        txt = render_body_text(raw_txt)
        
        kb = []
        for c in all_countries:
            _, emoji_id = get_country_flag_info(c)
            if not emoji_id:
                emoji_id = "5780471598922337683"
            
            otp_price = bot_settings.get("otp_reward", 0.0)
            # 🌟 ম্যানুয়ালি অ্যাড করা Voltx/StexSMS/Zebrasms/Yesms সার্ভিসে কাস্টম রেট সেট করা থাকলে সেটা নিবে (Auto Range গুলো এডমিনের গ্লোবাল OTP REWARD রেটই ব্যবহার করবে)
            if c in stex_cnts and not IS_CHILD and not global_rate_on():
                custom_rate = bot_settings.get("stex_service_rates", {}).get(service, {}).get(c)
                if custom_rate is not None: otp_price = custom_rate
            # 🌟 ফাইলের নির্দিষ্ট কোনো রেট থাকলে সেটা নিয়ে আসবে (সবচেয়ে বেশি প্রায়রিটি)
            for b in number_batches.values():
                if (not global_rate_on()) and b.get("service") == service and b.get("country") == c and "rate" in b and b.get("numbers"):
                    otp_price = b.get("rate")
                    break
            for b in number_batches.values():
                if b.get("provider") == "nexor" and b.get("service") == service and b.get("country") == c and b.get("numbers"):
                    otp_price = float(bot_settings.get("nexor_rate", 0.0))
                    break
            for b in number_batches.values():
                if b.get("provider") == "ivas" and b.get("service") == service and b.get("country") == c and b.get("numbers"):
                    otp_price = float(bot_settings.get("ivas_rate", 0.0))
                    break
                    
            _ap = agent_price_for_country(chat_id, service, c)
            if _ap is not None:
                otp_price = _ap
            kb.append([{"text": f"{c} - {otp_price} TK/OTP", "icon_custom_emoji_id": emoji_id, "callback_data": _cbd(f"g_c_{service}_{c}"), "style": "success"}])
        
        
        for b in c_msg.get("buttons", []): 
            b_copy = b.copy()
            if "style" not in b_copy: b_copy["style"] = "primary"
            kb.append([b_copy])
            
        kb.append([{"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "back_to_services", "style": "danger"}])
        edit_message(chat_id, msg_id, txt, reply_markup={"inline_keyboard": kb})

    elif data.startswith("g_c_") or data.startswith("c_n_"):
        # ১. গ্লোবাল কুলডাউন চেক (সকল নাম্বার মেথডের জন্য)
        now = time.time()
        if now - user_cooldowns.get(chat_id, 0) < cfg_for(chat_id, "cooldown"):
            answer_callback(call["id"], f"⌛ Please wait {int(cfg_for(chat_id, 'cooldown') - (now - user_cooldowns.get(chat_id, 0)))}s.", show_alert=True)
            return
        
        # কুলডাউন আপডেট
        user_cooldowns[chat_id] = now
        
        # আগের নাম্বার এক্সপায়ার করা
        expire_previous_number(chat_id)

        # যদি সার্চ নাম্বার থেকে আসে
        if data.startswith("c_n_s_"):
            parts_s = data.split("_", 4)
            raw_query = parts_s[3] if len(parts_s) > 3 else ""
            query = _clean_rid(raw_query) or raw_query
            service_from_cb = parts_s[4] if len(parts_s) > 4 else None
                
            edit_message(chat_id, msg_id, render_body_text("⌛ <i>Processing... Finding Number...</i>"))
            wait_msg_id = msg_id
            
            found_indices = []
            for b_id, b_data in number_batches.items():
                for idx, n_obj in enumerate(b_data["numbers"]):
                    if n_obj["num"].replace("+", "").startswith(query) and chat_id not in n_obj.get("used_by", []):
                        found_indices.append((b_id, idx))
            
            fetched_nums = []
            if not found_indices:
                api_found = False
                # SL range request always returns exactly one number per click.
                # Other providers keep the configured num_req behavior.
                req_count = 1 if _is_sl_range(query) else max(1, int(cfg_for(chat_id, "num_req") or 1))
                
                # Provider fetch (parallel only for non-SL ranges)
                if len(fetched_nums) < req_count:
                    need = req_count - len(fetched_nums)
                    fetch_arg = raw_query if _is_mk_range(raw_query) else query
                    got = list(_fetch_pool.map(lambda _i: fetch_for(chat_id, fetch_arg)[0], range(need)))
                    for num_str in got:
                        if not num_str or num_str in fetched_nums:
                            continue
                        fetched_nums.append(num_str)
                        stex_assigned_numbers[num_str] = chat_id
                        agent_mark_number(chat_id, num_str, query)
                        assigned_number_rates[num_str] = (_sl_range_price(query) if _is_sl_range(query)
                                                          else resolve_manual_service_rate("stex", service_from_cb, query))
                        if _is_sl_range(query):
                            sl_assigned_numbers.add(re.sub(r"\D", "", str(num_str)))
                        api_found = True
                        total_assigned_stats += 1

                if not api_found:
                    err_msg = "❌ Number out of stock!"
                    if _is_mk_range(query) and time.time() - MK_LAST_ERROR.get("time", 0) < 15 and MK_LAST_ERROR.get("msg"):
                        err_msg = f"❌ MK: {MK_LAST_ERROR['msg'][:160]}"
                    elif _is_sl_range(query) and time.time() - SL_LAST_ERROR.get("time", 0) < 15 and SL_LAST_ERROR.get("msg"):
                        err_msg = f"❌ SL: {SL_LAST_ERROR['msg'][:160]}"
                    elif time.time() - STEX_LAST_ERROR.get("time", 0) < 15 and STEX_LAST_ERROR.get("msg"):
                        err_msg = f"❌ Stex: {STEX_LAST_ERROR['msg'][:160]}"
                    elif _is_stex_console_only() and not _is_sl_range(query) and not _is_mk_range(query):
                        err_msg = "❌ Stex is console-only! Use RC-<range> for MK or toggle Stex mode in admin panel."
                    answer_callback(call["id"], err_msg, show_alert=True)
                    delete_message(chat_id, wait_msg_id)
                    return
                save_db()
            else:
                random.shuffle(found_indices)
                for b_id, idx in found_indices:
                    target_count = 1 if _is_sl_range(query) else max(1, int(cfg_for(chat_id, "num_req") or 1))
                    if len(fetched_nums) >= target_count: break
                    n_obj = number_batches[b_id]["numbers"][idx]
                    num_str = n_obj["num"]
                    fetched_nums.append(num_str)
                    
                    # 🌟 Save File Specific Rate
                    assigned_number_rates[re.sub(r"\D", "", num_str)] = float(number_batches[b_id].get("rate", bot_settings.get("otp_reward", 0.0)))
                    if number_batches[b_id].get("provider") == "nexor":
                        register_nexor_number(num_str, chat_id, number_batches[b_id].get("service", ""), number_batches[b_id].get("country", ""))
                    elif number_batches[b_id].get("provider") == "ivas":
                        register_ivas_number(num_str, chat_id, number_batches[b_id].get("service", ""), number_batches[b_id].get("country", ""))
                    
                    n_obj["shares"] += 1
                    n_obj["used_by"].append(chat_id)
                    total_assigned_stats += 1
                    if n_obj["shares"] >= cfg_for(chat_id, "num_share") or 1:
                        n_obj["to_remove"] = True
                        used_numbers_list.append(num_str)
                for b_id in number_batches:
                    number_batches[b_id]["numbers"] = [n for n in number_batches[b_id]["numbers"] if not n.get("to_remove")]
                save_db()
                
            kb = []
            if service_from_cb:
                app_full_name, _ = get_service_info_html(service_from_cb)
                emoji_id_srv = "5337302974806922068"
                for app_key, app_data in bot_settings.get("premium_apps", {}).items():
                    if service_from_cb.upper() == app_key or service_from_cb.upper() in app_key or app_key in service_from_cb.upper():
                        if "id" in app_data: emoji_id_srv = app_data["id"]; break
                kb.append([{"text": f"{app_full_name}", "icon_custom_emoji_id": emoji_id_srv, "callback_data": "ignore", "style": "primary"}])

            flags_db = bot_settings.get("premium_flags", {})
            country_emoji_html = ""
            for num in fetched_nums:
                char_flag, iso = get_flag_and_code(num)
                display_num = f"+{num}" if not str(num).startswith("+") else str(num)
                flag_emoji_id = "5780471598922337683"
                for flag_code, flag_data in flags_db.items():
                    if iso == flag_data.get("iso"):
                        if "id" in flag_data: 
                            flag_emoji_id = flag_data["id"]
                            country_emoji_html = f'<tg-emoji emoji-id="{flag_emoji_id}">{flag_data["char"]}</tg-emoji>'
                        break
                if not country_emoji_html: country_emoji_html = char_flag
                kb.append([{"text": f"{display_num}", "icon_custom_emoji_id": flag_emoji_id, "copy_text": {"text": display_num}, "style": "success"}])
            
            vtx_ext = ""
            srv_ext = f"_{service_from_cb}" if service_from_cb else ""
            kb.append([{"text": "Change Number", "icon_custom_emoji_id": "5465368548702446780", "callback_data": f"c_n_s_{query}{srv_ext}{vtx_ext}", "style": "danger"}])
            
            if service_from_cb:
                kb.append([{"text": "Change Country", "icon_custom_emoji_id": "5305517382138112561", "callback_data": f"g_s_{service_from_cb}", "style": "danger"}])
                
            kb.append([{"text": "OTP Group", "icon_custom_emoji_id": "5190447043545438788", "url": cfg_for(chat_id, "otp_link"), "style": "primary"}])
            
            text_numbers = render_body_text(f"{country_emoji_html} NEW NUMBER\n")
            # Change Number করলে পুরনো মেসেজ ডিলিট হয়ে নতুন মেসেজে নতুন নাম্বার আসবে
            delete_message(chat_id, wait_msg_id)
            msg_res = send_message(chat_id, text_numbers, reply_markup={"inline_keyboard": kb})
            new_msg_id = msg_res["result"]["message_id"] if msg_res and "result" in msg_res else wait_msg_id
            user_active_sessions[chat_id] = {
                "msg_id": new_msg_id, "nums": fetched_nums,
            }
            save_db()
            return

        # যদি আপলোড করা বা সার্ভিস থেকে আসে
        service, country = _nx_split(data[len("g_c_"):] if data.startswith("g_c_") else data[len("c_n_"):])

        available_indices = []
        # Check Local Stock First
        for b_id, b_data in number_batches.items():
            if b_data["service"] == service and b_data["country"] == country:
                for idx, n_obj in enumerate(b_data["numbers"]):
                    if chat_id not in n_obj.get("used_by", []):
                        available_indices.append((b_id, idx))

        # IF NO LOCAL STOCK, Check StexSMS Services
        if not available_indices:
            stex_srv_data = bot_settings.get("stex_services", {}).get(service, {}).get(country)
            target_range = None
            if stex_srv_data and len(stex_srv_data) > 0:
                target_range = random.choice(stex_srv_data)
            if target_range:
                user_cooldowns[chat_id] = 0
                handle_callback({"message": call["message"], "data": f"c_n_s_{target_range}_{service}", "id": call["id"]})
                return
            else:
                answer_callback(call["id"], "❌ Number out of stock or range missing!", show_alert=True)
                if data.startswith("c_n_"): delete_message(chat_id, msg_id)
                return

        random.shuffle(available_indices)
        
        fetched_nums = []
        for b_id, idx in available_indices:
            if len(fetched_nums) >= cfg_for(chat_id, "num_req"): break
            n_obj = number_batches[b_id]["numbers"][idx]
            
            fetched_nums.append(n_obj["num"])
            
            # 🌟 Save File Specific Rate
            assigned_number_rates[re.sub(r"\D", "", n_obj["num"])] = float(number_batches[b_id].get("rate", bot_settings.get("otp_reward", 0.0)))
            agent_mark_number(chat_id, n_obj["num"])
            if number_batches[b_id].get("provider") == "nexor":
                register_nexor_number(n_obj["num"], chat_id, number_batches[b_id].get("service", ""), number_batches[b_id].get("country", ""))
            elif number_batches[b_id].get("provider") == "ivas":
                register_ivas_number(n_obj["num"], chat_id, number_batches[b_id].get("service", ""), number_batches[b_id].get("country", ""))
            
            n_obj["shares"] += 1
            n_obj["used_by"].append(chat_id)
            total_assigned_stats += 1
            
            if n_obj["shares"] >= cfg_for(chat_id, "num_share") or 1:
                n_obj["to_remove"] = True
                used_numbers_list.append(n_obj["num"])

        for b_id in number_batches:
            number_batches[b_id]["numbers"] = [n for n in number_batches[b_id]["numbers"] if not n.get("to_remove")]
        save_db()

        if not fetched_nums:
            answer_callback(call["id"], "❌ You have already taken all numbers or stock is empty!", show_alert=True)
            if data.startswith("c_n_"): delete_message(chat_id, msg_id)
            return

        app_full_name, _ = get_service_info_html(service)
        emoji_id = "5337302974806922068"
        apps_db = bot_settings.get("premium_apps", {})
        for app_key, app_data in apps_db.items():
            if service.upper() == app_key or service.upper() in app_key or app_key in service.upper():
                if "id" in app_data:
                    emoji_id = app_data["id"]
                    break
        kb = [[{"text": f"{app_full_name}", "icon_custom_emoji_id": emoji_id, "callback_data": "ignore", "style": "primary"}]]
        
        flags_db = bot_settings.get("premium_flags", {})
        country_emoji_html = ""
        for num in fetched_nums:
            char_flag, iso = get_flag_and_code(num)
            display_num = f"+{num}" if not num.startswith("+") else num
            
            flag_emoji_id = "5780471598922337683" # Default Flag
            for flag_code, flag_data in flags_db.items():
                if iso == flag_data.get("iso"):
                    if "id" in flag_data: 
                        flag_emoji_id = flag_data["id"]
                        country_emoji_html = f'<tg-emoji emoji-id="{flag_emoji_id}">{flag_data["char"]}</tg-emoji>'
                    break
            
            if not country_emoji_html: country_emoji_html = char_flag
            kb.append([{"text": f"{display_num}", "icon_custom_emoji_id": flag_emoji_id, "copy_text": {"text": display_num}, "style": "success"}])
            
        kb.append([{"text": "Change Number", "icon_custom_emoji_id": "5465368548702446780", "callback_data": f"c_n_{service}_{country}", "style": "danger"}])
                   
        c_btns = bot_settings["custom_messages"].get("get_number", {}).get("buttons", [])
        for c_b in c_btns: 
            b_copy = c_b.copy()
            if "style" not in b_copy: b_copy["style"] = "primary"
            kb.append([b_copy])
            
        kb.append([{"text": "Change Country", "icon_custom_emoji_id": "5305517382138112561", "callback_data": f"g_s_{service}", "style": "danger"}])
        kb.append([{"text": "OTP Group", "icon_custom_emoji_id": "5190447043545438788", "url": cfg_for(chat_id, "otp_link"), "style": "primary"}])
        
        text_numbers = render_body_text(f"{country_emoji_html} NEW NUMBER\n")
        # Change Number করলে পুরনো মেসেজ ডিলিট হয়ে নতুন মেসেজে নতুন নাম্বার আসবে
        delete_message(chat_id, msg_id)
        msg_res = send_message(chat_id, text_numbers, reply_markup={"inline_keyboard": kb})
        if msg_res and "result" in msg_res:
            user_active_sessions[chat_id] = {
                "msg_id": msg_res["result"]["message_id"], "nums": fetched_nums,
            }
            save_db()

    elif data.startswith("wapp_") or data.startswith("wrej_"):
        # অ্যাডমিন চেক (User ID চেক করতে হবে)
        if not _can_process_withdraw(call["from"]["id"], data):
            answer_callback(call["id"], "🚫 Only Bot Admins can process withdrawals!", show_alert=True)
            return

        approve = data.startswith("wapp_")
        req_id = data[5:].partition("|")[0]
        if msg_id in _wd_cards.get(chat_id, []):
            _wd_cards[chat_id].remove(msg_id)
        req_data = _claim_withdraw(req_id, "approved" if approve else "rejected")
        if req_data is not None and not req_data.get("number"):
            found = re.search(r"NUMBER:\s*(.+)", call["message"].get("text", ""))
            if found and found.group(1).strip() != "N/A":
                req_data["number"] = found.group(1).strip()
                db.collection('withdrawals').document(req_id).set({"number": req_data["number"]}, merge=True)

        if req_data is None:
            answer_callback(call["id"], "❌ Request already processed!", show_alert=True)
        else:
            answer_callback(call["id"], "✅ Accepted" if approve else "❌ Rejected")
            u_id, amt = int(req_data["user_id"]), req_data["amount"]
            if not approve:
                update_balance(u_id, amt)
                send_message(u_id, render_body_text(f"❌ Your {amt} TK withdrawal request was rejected. Balance refunded."))
            else:
                send_message(u_id, render_body_text(f"{PEM['ok']} Your {amt} TK withdrawal request has been paid successfully!"))

        if req_data is not None:
            num = str(req_data.get("number", ""))
            full_name = html.escape(str(req_data.get("full_name", u_id)))
            masked_num = num or "N/A"
            status_text = "APPROVED" if approve else "REJECTED"
            emoji_icon_id = "5352694861990501856" if approve else "5420130255174145507"
            new_text = f"🎙 <b>WITHDRAWAL {status_text}</b>\n\n👤 <b>USER:</b> <a href='tg://user?id={u_id}'>{full_name}</a>\n💳 <b>WITHDRAWAL:</b> {amt} TK\n🍏 <b>NUMBER:</b> <code>{html.escape(masked_num)}</code>\n🏦 <b>METHOD:</b> {req_data['method']}\n\n🧾 <b>REQ ID:</b> {req_id}\n👨‍⚖️ <b>PROCESSED BY ADMIN</b>"
            kb = {"inline_keyboard": [[{"text": status_text, "icon_custom_emoji_id": emoji_icon_id, "callback_data": "ignore", "style": "success" if approve else "danger"}]]}
            edit_message(chat_id, msg_id, render_body_text(new_text), reply_markup=kb)

# ==========================================
# Polling Loop
# ==========================================
def poll_otp_with_status(number_id, num_str, owner_id, api_key):
    if _is_stex_console_only():
        return
    headers = {"X-API-Key": api_key}
    for _ in range(150): # 150 * 4 seconds = 10 Minutes Polling
        try:
            res = requests.get(f"{STEX_BASE_URL}/api/v1/numbers/{number_id}/sms", headers=headers, timeout=10)
            data = res.json()
            if data.get("success") and data.get("otp"):
                otp = str(data["otp"])
                msg_text = data.get("message", f"Your code is {otp}")
                
                # 🌟 সম্পূর্ণ মেসেজ থেকে ড্যাশসহ বা বড় OTP খোঁজার ফিক্স
                extracted_otp = extract_otp_code(msg_text)
                if extracted_otp and len(extracted_otp) > len(otp):
                    otp = extracted_otp
                    
                # 🌟 সম্পূর্ণ মেসেজ থেকে সার্ভিস/অ্যাপ চেনার ফিক্স
                app_name = data.get("service", "StexSMS Service")
                detected_app = detect_service(msg_text)
                if detected_app:
                    app_name = detected_app
                
                if claim_processed_otp(num_str, otp, [f"POLL_{number_id}_{otp}"]):
                    
                    char, iso = get_flag_and_code(num_str)
                    app_full_name, prem_app_html = get_service_info_html(app_name, msg_text)
                    
                    save_db()
                    
                    display_num = f"+{num_str}" if not str(num_str).startswith("+") else str(num_str)
                    masked = mask_number(display_num)
                    lang = detect_language(msg_text)
                    
                    display_msg = render_body_text(f"╔═══════════════╗\n║ {prem_app_html} {get_flag_info_html(display_num)} {masked} {lang}\n╚═══════════════╝")
                    
                    fw_card = build_fw_card(app_full_name or app_name, _fw_range_from_number(num_str), otp, msg_text, prem_app_html, get_flag_info_html(display_num))
                    _fw_mark(otp)
                    _fw_mark_number(num_str)
                    _forward_card_to_groups(fw_card, otp)
                    threading.Thread(target=_forward_otp_groups, args=(display_num, otp, prem_app_html, (LANG_MAP.get(lang, "English") if 'LANG_MAP' in globals() else str(lang).replace("#", "")), iso), daemon=True).start()
                    
                    inbox_msg = render_body_text(f"╔═══════════════╗\n║ {prem_app_html} {get_flag_info_html(display_num)} {display_num} {lang}\n╚═══════════════╝")
                    inbox_kb = [[{"text": f"{otp}", "icon_custom_emoji_id": "5353022963132174959", "copy_text": {"text": otp}, "style": "success"}]]
                    
                    reward = (get_number_rate(num_str) if re.sub(r"\D", "", str(num_str)) in sl_assigned_numbers
                              else (float(bot_settings.get("otp_reward", 0.0)) if IS_CHILD else get_number_rate(num_str)))
                    if reward > 0:
                        update_balance(owner_id, reward)
                        inbox_kb.append([{"text": f"Added {reward} tk", "icon_custom_emoji_id": "5420396762189831222", "callback_data": "ignore", "style": "primary"}])
                    if db:
                        bump_otp_counters(owner_id)
                    
                    send_message(owner_id, inbox_msg, reply_markup={"inline_keyboard": inbox_kb})
                break
        except: pass
        time.sleep(4)

POLL_INTERVAL = 0.35                     # fast polling between provider polls
_poll_pool = ThreadPoolExecutor(max_workers=16)
_fetch_pool = ThreadPoolExecutor(max_workers=16)

def _digits(x):
    return re.sub(r"\D", "", str(x or ""))

def _same_number(a, b):
    a, b = _digits(a), _digits(b)
    if not a or not b:
        return False
    return a == b or (len(a) >= 8 and len(b) >= 8 and (a.endswith(b[-8:]) or b.endswith(a[-8:])))

def _find_otp_owner(num):
    """Who owns this number?  API numbers first (exact), then bot sessions."""
    try:
        with _api_lock:
            found = _find_api_number(num)
        if found and found[1].get("uid") is not None:
            return _uid_int(found[1]["uid"])
    except Exception:
        pass
    for uid, sd in list(user_active_sessions.items()):
        for n in sd.get("nums", []):
            if _same_number(n, num):
                return _uid_int(uid)
    for n, o in list(stex_assigned_numbers.items()):
        if _same_number(n, num):
            return _uid_int(o)
    return None

# ==========================================
# 📣 FORWARD GROUP CARD  (bot OTP + provider console, same design)
#   New Otp receive
#   Service : ...
#   Range : ...
#   Otp : ...
#   Full Message : ...
#
#   Powared By RC
# ==========================================
PREMIUM_PACK_APPS = [["Facebook", "📘", "5296523110734930940"], ["WhatsApp", "💬", "5296439324512918594"], ["Telegram", "✈️", "5294193228415801857"], ["WhatsApp Businesses", "💼", "5336814486701514414"], ["Imo", "💭", "5296393407017556498"], ["Instagram", "📸", "5296719399330292238"], ["Apple", "🍎", "5294101883051353361"], ["Google", "🔍", "5335010201005231986"], ["Microsoft", "🪟", "5334880948259427772"], ["Other", "📶", "5305517382138112561"], ["Teams", "🧑‍🤝‍🧑", "5334590977837403844"], ["Tiktok", "🎵", "5339213256001102461"], ["Bkash", "🏦", "5348469219761626211"], ["Rocket", "🚀", "5346042941196507141"], ["Bybit", "📈", "5348372939479751825"], ["Binance", "💱", "5348212415077064131"], ["Melbet", "🌟", "5337102391244263212"], ["Snapchat", "👻", "5359441366554255082"], ["Uber", "🚗", "5298715455316303708"], ["PayPal", "💵", "5776103539872896061"], ["Discord", "🎬", "5116246243646898866"], ["Amazon", "🌟", "4995019580536524226"], ["Viber", "💜", "5463060437572528782"], ["Linkedin", "💼", "6224222994265279792"], ["Line", "🔒", "5399818044866327279"], ["Wechat", "🌟", "5782757599560602950"], ["Twitter", "🐦", "5215726959056662534"], ["Reddit", "👽", "4992421103847604984"], ["Pinterest", "📌", "5346103513120258857"], ["Twitch", "🎮", "5233333563306301418"], ["Zoom", "📹", "5881799193219043268"], ["Signal", "💬", "5293998404404272267"], ["Slack", "💻", "4994972469040251302"], ["Skype", "☎️", "4992613535562334989"], ["Netflix", "🎥", "6255738712664050133"], ["Spotify", "🎵", "5411392711146095115"], ["Amazon Prime", "📺", "6111801057061374810"], ["Hoichoi", "🍿", "6104822598493801746"], ["Daraz", "📦", "5336879280578138635"], ["Foodpanda", "🐼", "5336879280578138635"], ["Pathao", "🛵", "5336879280578138635"], ["AliExpress", "🛒", "5336879280578138635"], ["Shopee", "🛍️", "5336879280578138635"], ["Payoneer", "💳", "5336879280578138635"], ["Wise", "🦉", "5336879280578138635"], ["ChatGPT", "🤖", "5296516998996445955"], ["Notion", "📓", "5336879280578138635"], ["GitHub", "🐙", "5417836094098007862"], ["Canva", "🖌️", "5111661409008092227"], ["Figma", "🎨", "5336879280578138635"], ["Upwork", "💼", "5336879280578138635"], ["Fiverr", "🟢", "5336879280578138635"], ["Yahoo", "🌐", "5336879280578138635"], ["Dropbox", "☁️", "5336879280578138635"], ["Coursera", "📚", "5336879280578138635"], ["Duolingo", "🗣️", "5336879280578138635"]]
PREMIUM_PACK_FLAGS = [["1", "US", "United States", "🇺🇸", "5913463998522592692"], ["380", "UA", "Ukraine", "🇺🇦", "5911406692007941050"], ["48", "PL", "Poland", "🇵🇱", "5913550391789752571"], ["7", "KZ", "Kazakhstan", "🇰🇿", "5913724621433082323"], ["86", "CN", "China", "🇨🇳", "5913779335021466780"], ["994", "AZ", "Azerbaijan", "🇦🇿", "5911197578640233518"], ["374", "AM", "Armenia", "🇦🇲", "5913272455866093666"], ["79", "RU", "Russia", "🇷🇺", "5913274246867456342"], ["998", "UZ", "Uzbekistan", "🇺🇿", "5911051846104912282"], ["49", "DE", "Germany", "🇩🇪", "5911096835887337583"], ["81", "JP", "Japan", "🇯🇵", "5913293711659241040"], ["90", "TR", "Turkey", "🇹🇷", "5910995113881901195"], ["375", "BY", "Belarus", "🇧🇾", "5911011185649521599"], ["44", "GB", "United Kingdom", "🇬🇧", "5913443365499703513"], ["91", "IN", "India", "🇮🇳", "5913754823643107921"], ["55", "BR", "Brazil", "🇧🇷", "5911148568768418614"], ["260", "ZM", "Zambia", "🇿🇲", "5913564754160389778"], ["967", "YE", "Yemen", "🇾🇪", "5913346492512341993"], ["44", "GB", "Wales", "🏴󠁧󠁢󠁷󠁬󠁳󠁿", "5911297801702084799"], ["84", "VN", "Vietnam", "🇻🇳", "5913428887164949581"], ["379", "VA", "Holy See (Vatican City State)", "🇻🇦", "5911211932420938860"], ["678", "VU", "Vanuatu", "🇻🇺", "5913511535220625585"], ["598", "UY", "Uruguay", "🇺🇾", "5913623088406204470"], ["971", "AE", "United Arab Emirates", "🇦🇪", "5913726554168365343"], ["256", "UG", "Uganda", "🇺🇬", "5913488939397681980"], ["993", "TM", "Turkmenistan", "🇹🇲", "5913315521503170180"], ["216", "TN", "Tunisia", "🇹🇳", "5911332947419468671"], ["1", "TT", "Trinidad and Tobago", "🇹🇹", "5911228635548750294"], ["228", "TG", "Togo", "🇹🇬", "5913423260757790970"], ["66", "TH", "Thailand", "🇹🇭", "5913617968805187987"], ["255", "TZ", "Tanzania", "🇹🇿", "5911418949844603556"], ["992", "TJ", "Tajikistan", "🇹🇯", "5911287639809463107"], ["41", "CH", "Switzerland", "🇨🇭", "5913271227505448072"], ["46", "SE", "Sweden", "🇸🇪", "5911156510162949403"], ["268", "SZ", "Eswatini (Swaziland)", "🇸🇿", "5913374525763883286"], ["597", "SR", "Suriname", "🇸🇷", "5913275539652611719"], ["249", "SD", "Sudan", "🇸🇩", "5911387497799094470"], ["34", "ES", "Spain", "🇪🇸", "5911193287967904547"], ["94", "LK", "Sri Lanka", "🇱🇰", "5911293163137406640"], ["211", "SS", "South Sudan", "🇸🇸", "5911406262511211744"], ["27", "ZA", "South Africa", "🇿🇦", "5911203119148044594"], ["252", "SO", "Somalia", "🇸🇴", "5911397852965244436"], ["677", "SB", "Solomon Islands", "🇸🇧", "5911482712929080608"], ["386", "SI", "Slovenia", "🇸🇮", "5913431983836368644"], ["421", "SK", "Slovakia", "🇸🇰", "5913751666842145020"], ["65", "SG", "Singapore", "🇸🇬", "5911531460808051849"], ["232", "SL", "Sierra Leone", "🇸🇱", "5911210450657218661"], ["248", "SC", "Seychelles", "🇸🇨", "5911185183364616913"], ["381", "RS", "Serbia", "🇷🇸", "5913592598433369871"], ["221", "SN", "Senegal", "🇸🇳", "5910995302860461643"], ["44", "GB", "Scotland", "🏴󠁧󠁢󠁳󠁣󠁴󠁿", "5911460091336331851"], ["239", "ST", "Sao Tome and Principe", "🇸🇹", "5913574331937462345"], ["378", "SM", "San Marino", "🇸🇲", "5913587968458625465"], ["685", "WS", "Samoa", "🇼🇸", "5913325971158602854"], ["1", "KN", "Saint Kitts and Nevis", "🇰🇳", "5913691898077253637"], ["1", "VC", "Saint Vincent and the Grenadines", "🇻🇨", "5911318941531116255"], ["1", "LC", "Saint Lucia", "🇱🇨", "5911243659344351824"], ["970", "PS", "Palestine", "🇵🇸", "5913684768431541668"], ["250", "RW", "Rwanda", "🇷🇼", "5911455229433352234"], ["40", "RO", "Romania", "🇷🇴", "5913460373570195273"], ["974", "QA", "Qatar", "🇶🇦", "5911260864983339619"], ["1", "PR", "Puerto Rico", "🇵🇷", "5911504350974317480"], ["351", "PT", "Portugal", "🇵🇹", "5911023653939581472"], ["63", "PH", "Philippines", "🇵🇭", "5911268638874145162"], ["51", "PE", "Peru", "🇵🇪", "5911207993935925780"], ["595", "PY", "Paraguay", "🇵🇾", "5911014265141072316"], ["675", "PG", "Papua", "🇵🇬", "5911107251183030903"], ["507", "PA", "Panama", "🇵🇦", "5913428968769327174"], ["680", "PW", "Palau", "🇵🇼", "5911283903187915549"], ["92", "PK", "Pakistan", "🇵🇰", "5913705895375672082"], ["968", "OM", "Oman", "🇴🇲", "5913570801474343473"], ["47", "NO", "Norway", "🇳🇴", "5913617397574537046"], ["234", "NG", "Nigeria", "🇳🇬", "5911143844304393105"], ["227", "NE", "Niger", "🇳🇪", "5911270086278124251"], ["64", "NZ", "New Zealand", "🇳🇿", "5913640044937089340"], ["31", "NL", "Netherlands", "🇳🇱", "5913367645226275100"], ["977", "NP", "Nepal", "🇳🇵", "5913496520014958723"], ["264", "NA", "Namibia", "🇳🇦", "5911108535378252443"], ["258", "MZ", "Mozambique", "🇲🇿", "5911333419865871464"], ["212", "MA", "Morocco", "🇲🇦", "5911482111633658301"], ["382", "ME", "Montenegro", "🇲🇪", "5913239436157522151"], ["976", "MN", "Mongolia", "🇲🇳", "5911041383564580038"], ["377", "MC", "Monaco", "🇲🇨", "5911245347266500057"], ["373", "MD", "Moldova, Republic of", "🇲🇩", "5913456847402045950"], ["960", "MV", "Maldives", "🇲🇻", "5913501399097806832"], ["223", "ML", "Mali", "🇲🇱", "5911305266355245916"], ["356", "MT", "Malta", "🇲🇹", "5911023714069123567"], ["1", "BM", "Bermuda", "🇧🇲", "5913680005312811090"], ["596", "MQ", "Martinique", "🇲🇶", "5911378005921370347"], ["692", "MH", "Marshall Islands", "🇲🇭", "5913235935759175692"], ["230", "MU", "Mauritius", "🇲🇺", "5913291113204027321"], ["52", "MX", "Mexico", "🇲🇽", "5913687302462246518"], ["691", "FM", "Micronesia, Federated States of", "🇫🇲", "5911271104185373336"], ["60", "MY", "Malaysia", "🇲🇾", "5913654360063087453"], ["254", "KE", "Kenya", "🇰🇪", "5911154710571651231"], ["261", "MG", "Madagascar", "🇲🇬", "5913766918271012920"], ["389", "MK", "Republic of North Macedonia", "🇲🇰", "5913394029210374721"], ["352", "LU", "Luxembourg", "🇱🇺", "5913390842344640293"], ["370", "LT", "Lithuania", "🇱🇹", "5911172315642597775"], ["423", "LI", "Liechtenstein", "🇱🇮", "5911166650580734660"], ["218", "LY", "Libya", "🇱🇾", "5911236989260140996"], ["231", "LR", "Liberia", "🇱🇷", "5913324167272337727"], ["686", "KI", "Kiribati", "🇰🇮", "5911294443037660118"], ["383", "XK", "Kosovo", "🇽🇰", "5911433681582429010"], ["965", "KW", "Kuwait", "🇰🇼", "5913290705182134003"], ["996", "KG", "Kyrgyzstan", "🇰🇬", "5911202161370337549"], ["856", "LA", "Lao People's Democratic Republic", "🇱🇦", "5913718526874489279"], ["371", "LV", "Latvia", "🇱🇻", "5913738489882480243"], ["961", "LB", "Lebanon", "🇱🇧", "5911504273664905447"], ["266", "LS", "Lesotho", "🇱🇸", "5911059881988723711"], ["62", "ID", "Indonesia", "🇮🇩", "5913479361620611038"], ["98", "IR", "Iran", "🇮🇷", "5911308891307643032"], ["964", "IQ", "Iraq", "🇮🇶", "5911382442622587735"], ["353", "IE", "Ireland", "🇮🇪", "5913440715504881532"], ["972", "IL", "Israel", "🇮🇱", "5911471936856134692"], ["39", "IT", "Italy", "🇮🇹", "5913688444923547525"], ["1", "JM", "Jamaica", "🇯🇲", "5913232280742006526"], ["962", "JO", "Jordan", "🇯🇴", "5913234136167878475"], ["354", "IS", "Iceland", "🇮🇸", "5911047899029967246"], ["36", "HU", "Hungary", "🇭🇺", "5913767635530551104"], ["504", "HN", "Honduras", "🇭🇳", "5911406889576436289"], ["509", "HT", "Haiti", "🇭🇹", "5913459789454643194"], ["592", "GY", "Guyana", "🇬🇾", "5913579412883771480"], ["245", "GW", "Bissau", "🇬🇼", "5911398694778836149"], ["224", "GN", "Guinea", "🇬🇳", "5913471858312744319"], ["502", "GT", "Guatemala", "🇬🇹", "5913324858762072330"], ["1", "GD", "Grenada", "🇬🇩", "5913228063084121946"], ["30", "GR", "Greece", "🇬🇷", "5911210399117611448"], ["233", "GH", "Ghana", "🇬🇭", "5913391155877252952"], ["995", "GE", "Georgia", "🇬🇪", "5913434771270144023"], ["220", "GM", "Gambia", "🇬🇲", "5913657267755945883"], ["241", "GA", "Gabon", "🇬🇦", "5911037896051137264"], ["33", "FR", "France", "🇫🇷", "5913605586414473124"], ["358", "FI", "Finland", "🇫🇮", "5911041344909873378"], ["679", "FJ", "Fiji", "🇫🇯", "5911393832875856716"], ["251", "ET", "Ethiopia", "🇪🇹", "5911078333168227043"], ["1", "DO", "Dominican Republic", "🇩🇴", "5911152099231536123"], ["670", "TL", "Timor-Leste", "🇹🇱", "5911141915864076479"], ["593", "EC", "Ecuador", "🇪🇨", "5911273865849347408"], ["20", "EG", "Egypt", "🇪🇬", "5913694831539916769"], ["503", "SV", "El Salvador", "🇸🇻", "5913238624408703010"], ["44", "GB", "England", "🏴󠁧󠁢󠁥󠁮󠁧󠁿", "5913475719488344315"], ["372", "EE", "Estonia", "🇪🇪", "5910986042910969906"], ["1", "DM", "Dominica", "🇩🇲", "5911377121158107430"], ["253", "DJ", "Djibouti", "🇩🇯", "5911407709915190157"], ["45", "DK", "Denmark", "🇩🇰", "5911206009661034712"], ["357", "CY", "Cyprus", "🇨🇾", "5911023550860366409"], ["385", "HR", "Croatia", "🇭🇷", "5913692684056269311"], ["506", "CR", "Costa Rica", "🇨🇷", "5911261745451635030"], ["242", "CG", "Congo", "🇨🇬", "5911338788574990168"], ["243", "CD", "Congo, The Democratic Republic of the", "🇨🇩", "5913770362834783827"], ["269", "KM", "Comoros", "🇰🇲", "5911338582416560604"], ["855", "KH", "Cambodia", "🇰🇭", "5913699998385573485"], ["237", "CM", "Cameroon", "🇨🇲", "5911172109484167745"], ["1", "CA", "Canada", "🇨🇦", "5913623736946265914"], ["238", "CV", "Cape Verde", "🇨🇻", "5913571501554012193"], ["236", "CF", "Central African Republic", "🇨🇫", "5913443245240619222"], ["235", "TD", "Chad", "🇹🇩", "5913299849167507310"], ["420", "CZ", "Czechia", "🇨🇿", "5911198691036764307"], ["56", "CL", "Chile", "🇨🇱", "5911470957603592832"], ["57", "CO", "Colombia", "🇨🇴", "5913773060074246009"], ["257", "BI", "Burundi", "🇧🇮", "5913766441529642752"], ["267", "BW", "Botswana", "🇧🇼", "5911513782722499475"], ["387", "BA", "Bosnia and Herzegovina", "🇧🇦", "5913700002680541032"], ["591", "BO", "Bolivia", "🇧🇴", "5913638795101606133"], ["975", "BT", "Bhutan", "🇧🇹", "5913236734623093021"], ["229", "BJ", "Benin", "🇧🇯", "5913735869952430547"], ["54", "AR", "Argentina", "🇦🇷", "5913573356979884082"], ["61", "AU", "Australia", "🇦🇺", "5913632326880858455"], ["43", "AT", "Austria", "🇦🇹", "5911338831524664592"], ["1", "BS", "Bahamas", "🇧🇸", "5911451643135660214"], ["973", "BH", "Bahrain", "🇧🇭", "5913581663446634403"], ["880", "BD", "Bangladesh", "🇧🇩", "5911365056594973179"], ["1", "BB", "Barbados", "🇧🇧", "5911016996740272263"], ["32", "BE", "Belgium", "🇧🇪", "5913529642802745141"], ["501", "BZ", "Belize", "🇧🇿", "5913355005137522807"], ["1", "AG", "Antigua and Barbuda", "🇦🇬", "5913389025573475085"], ["244", "AO", "Angola", "🇦🇴", "5913753316109586411"], ["376", "AD", "Andorra", "🇦🇩", "5911314702398396902"], ["213", "DZ", "Algeria", "🇩🇿", "5913782968563800236"], ["355", "AL", "Albania", "🇦🇱", "5911357458797826163"], ["93", "AF", "Afghanistan", "🇦🇫", "5913492040364068694"], ["263", "ZW", "Zimbabwe", "🇿🇼", "5911092502265336396"], ["53", "CU", "Cuba", "🇨🇺", "5431551436502611633"], ["850", "KP", "Korea", "🇰🇵", "5434142701941437163"], ["58", "VE", "Venezuela", "🇻🇪", "5434009132753499322"], ["963", "SY", "Syria", "🇸🇾", "5433910876786670092"], ["95", "MM", "Myanmar", "🇲🇲", "5433666360003540231"], ["505", "NI", "Nicaragua", "🇳🇮", "5334807849418003620"], ["82", "KR", "South Korea", "🇰🇷", "5913371673905598425"], ["240", "GQ", "Equatorial Guinea", "🇬🇶", "5911306279967529251"], ["299", "GL", "Greenland", "🇬🇱", "5292014752283774878"], ["298", "FO", "Faroe Islands", "🇫🇴", "5296469342039327674"], ["225", "CI", "Côte d'Ivoire (Ivory Coast)", "🇨🇮", "5222233374948602940"], ["260", "ZM", "Zambia", "🇿🇲", "5913564754160389778"], ["673", "BN", "Brunei", "🇧🇳", "5911336409163109113"], ["359", "BG", "Bulgaria", "🇧🇬", "5294329219965272288"], ["226", "BF", "Burkina Faso", "🇧🇫", "5913407764515786948"], ["291", "ER", "Eritrea", "🇪🇷", "5433723401464198287"], ["265", "MW", "Malawi", "🇲🇼", "5433968339154122439"], ["222", "MR", "Mauritania", "🇲🇷", "5433859405898594234"], ["674", "NR", "Nauru", "🇳🇷", "5434131139889478358"], ["966", "SA", "Saudi Arabia", "🇸🇦", "4985897134424328239"], ["676", "TO", "Tonga", "🇹🇴", "5433640100573491806"], ["688", "TV", "Tuvalu", "🇹🇻", "5433684690923961019"], ["886", "TW", "Taiwan", "🇹🇼", "5366187256937726720"], ["852", "HK", "Hong Kong", "🇭🇰", "5292166459118606932"], ["853", "MO", "Macau", "🇲🇴", "6323557758096377611"], ["1", "AI", "Anguilla", "🇦🇮", "5780471598922337683"], ["297", "AW", "Aruba", "🇦🇼", "5780471598922337683"], ["1", "VG", "British Virgin Islands", "🇻🇬", "5780471598922337683"], ["1", "KY", "Cayman Islands", "🇰🇾", "5780471598922337683"], ["599", "CW", "Curacao", "🇨🇼", "5780471598922337683"], ["500", "FK", "Falkland Islands", "🇫🇰", "5780471598922337683"], ["594", "GF", "French Guiana", "🇬🇫", "5780471598922337683"], ["590", "GP", "Guadeloupe", "🇬🇵", "5780471598922337683"], ["1", "GU", "Guam", "🇬🇺", "5780471598922337683"], ["262", "YT", "Mayotte", "🇾🇹", "5780471598922337683"], ["1", "MS", "Montserrat", "🇲🇸", "5780471598922337683"], ["687", "NC", "New Caledonia", "🇳🇨", "5780471598922337683"], ["683", "NU", "Niue", "🇳🇺", "5780471598922337683"], ["672", "NF", "Norfolk Island", "🇳🇫", "5780471598922337683"], ["1", "MP", "Northern Mariana Islands", "🇲🇵", "5780471598922337683"], ["64", "PN", "Pitcairn Islands", "🇵🇳", "5780471598922337683"], ["262", "RE", "Reunion", "🇷🇪", "5780471598922337683"], ["290", "SH", "Saint Helena", "🇸🇭", "5780471598922337683"], ["690", "TK", "Tokelau", "🇹🇰", "5780471598922337683"], ["1", "TC", "Turks and Caicos Islands", "🇹🇨", "5780471598922337683"], ["1", "VI", "US Virgin Islands", "🇻🇮", "5780471598922337683"], ["681", "WF", "Wallis and Futuna", "🇼🇫", "5780471598922337683"], ["682", "CK", "Cook Islands", "🇨🇰", "5780471598922337683"], ["689", "PF", "French Polynesia", "🇵🇫", "5780471598922337683"], ["350", "GI", "Gibraltar", "🇬🇮", "5780471598922337683"], ["47", "SJ", "Svalbard and Jan Mayen", "🇸🇯", "5780471598922337683"], ["358", "AX", "Aland Islands", "🇦🇽", "5780471598922337683"], ["44", "JE", "Jersey", "🇯🇪", "5780471598922337683"], ["44", "GG", "Guernsey", "🇬🇬", "5780471598922337683"], ["44", "IM", "Isle of Man", "🇮🇲", "5226538255029121667"], ["508", "PM", "Saint Pierre and Miquelon", "🇵🇲", "5780471598922337683"], ["1", "SX", "Sint Maarten", "🇸🇽", "5461113820955027461"], ["599", "BQ", "Bonaire", "🇧🇶", "5780471598922337683"]]

def apply_premium_pack():
    """Load the Premium_App / Premium_Flag emoji packs into bot_settings.
    Apps: pack ids win (they are the admin's latest).  Flags: only calling codes
    that are not configured yet are added (first country of a code wins)."""
    try:
        apps_db = bot_settings.setdefault("premium_apps", {})
        for name, char, eid in PREMIUM_PACK_APPS:
            flat = re.sub(r"[^A-Z0-9]", "", name.upper())
            key = next((k for k in apps_db if re.sub(r"[^A-Z0-9]", "", k.upper()) == flat), name.upper())
            apps_db[key] = {"char": char, "id": eid, "name": name}
        flags_db = bot_settings.setdefault("premium_flags", {})
        for code, iso, name, char, eid in PREMIUM_PACK_FLAGS:
            if code not in flags_db:
                flags_db[code] = {"char": char, "iso": iso, "name": name, "id": eid}
        save_db()
    except Exception as ex:
        print(f"premium pack error: {ex}")

FW_RANGE_DIGITS = 6            # bot OTP: range = first N digits of the number + XXX
FW_DEDUP_SEC = 180             # same OTP seen on bot AND console within this time -> sent once
FW_MSG_MAX = 900               # full-message length cap (Telegram limit safety)
_fw_recent = {}                # otp -> time it was forwarded
_fw_recent_lock = threading.Lock()

def _fw_mark(otp):
    now = time.time()
    with _fw_recent_lock:
        _fw_recent[str(otp)] = now
        if len(_fw_recent) > 3000:
            for k in [k for k, t in _fw_recent.items() if now - t > FW_DEDUP_SEC]:
                _fw_recent.pop(k, None)

_fw_recent_nums = {}           # first4+last4 of a number -> time the bot forwarded its OTP

def _fw_num_key(num):
    d = _digits(num)
    return (d[:4] + d[-4:]) if len(d) >= 8 else d

def _fw_mark_number(num):
    k = _fw_num_key(num)
    if k:
        with _fw_recent_lock:
            _fw_recent_nums[k] = time.time()

def _fw_number_seen(num):
    k = _fw_num_key(num)
    with _fw_recent_lock:
        t = _fw_recent_nums.get(k)
    return bool(t and time.time() - t < FW_DEDUP_SEC)

def _fw_seen(otp):
    with _fw_recent_lock:
        t = _fw_recent.get(str(otp))
    return bool(t and time.time() - t < FW_DEDUP_SEC)

def _fw_range_from_number(num):
    d = _digits(num)
    if not d:
        return "N/A"
    try:
        with _api_lock:
            found = _find_api_number(d)
        rg = str((found[1] or {}).get("range", "")).strip() if found else ""
        if rg:
            return rg
    except Exception:
        pass
    return d[:FW_RANGE_DIGITS] + "XXX"

def _fw_flag_for_range(rng):
    """Premium flag for a range such as 22501XXX / 251922 / SLVN-ETH-3."""
    try:
        d = _digits(rng)
        if len(d) >= 2:
            return get_flag_info_html(d)
        iso = _sl_iso_from_name(rng) if '_sl_iso_from_name' in globals() else ""
        if iso:
            return get_flag_info_html(iso)
    except Exception:
        pass
    return "🌍"

def _fw_iso_for_range(rng):
    """Country short name (BD, CM, ...) of a range such as 22501XXX / 251922 / SLVN-ETH-3."""
    try:
        d = _digits(rng)
        if len(d) >= 2:
            return str(get_flag_and_code(d)[1] or "").upper()
        iso = _sl_iso_from_name(rng) if '_sl_iso_from_name' in globals() else ""
        return str(iso or "").upper()
    except Exception:
        return ""

_FW_CL_RE = re.compile("\x00CL(.*?)\x00", re.S)

def build_fw_card(service_name, rng, otp, full_msg, app_emoji="", flag_html="", country_iso=""):
    msg = str(full_msg or "").strip()
    if len(msg) > FW_MSG_MAX:
        msg = msg[:FW_MSG_MAX] + "…"
    e = lambda x: html.escape(str(x), quote=False)
    quote_tag = "<blockquote expandable>" if len(msg) > 300 else "<blockquote>"
    svc = f"{app_emoji} {e(service_name or 'Unknown')}".strip()
    rg = f"{flag_html} <code>{e(rng or 'N/A')}</code>".strip()
    iso = (country_iso or "").upper() or _fw_iso_for_range(rng)
    # shown only in Range Groups whose "Country" option is ON (see _forward_card_to_groups)
    country = f"\x00CL<b>Country :</b> <code>{e(iso)}</code>\n\x00" if iso else ""
    return (f"<b>New Otp receive</b>\n\n"
            f"<b>Service :</b> {svc}\n"
            f"<b>Range :</b> {rg}\n"
            f"{country}"
            f"<b>Otp :</b> <code>{e(otp)}</code>\n"
            f"<b>Full Message :</b>\n{quote_tag}{e(msg)}</blockquote>\n"
            f"<i>Powared By RC</i>")

# --- per-group send throttle: Telegram allows ~20 msgs/min per group, so keep >=3.1s apart ---
_grp_next = {}
_grp_lock = threading.Lock()
def _group_throttle(chat_id, gap=3.1, max_wait=60):
    """Waits so one group never gets more than ~19 msgs/min. Returns False (drop) if the queue is too long."""
    with _grp_lock:
        now = time.time()
        t = max(now, _grp_next.get(chat_id, 0))
        if t - now > max_wait:
            return False
        _grp_next[chat_id] = t + gap
    d = t - now
    if d > 0:
        time.sleep(d)
    return True

def _forward_card_to_groups(card_text, otp=None, groups=None):
    """RANGE GROUPS: full 'New Otp receive' card (bot OTPs + provider console)."""
    bot_url = f"https://t.me/{BOT_USERNAME}" if BOT_USERNAME else ""
    for rg in list(bot_settings.get("range_groups", []) if groups is None else groups):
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

def _forward_otp_groups(display_num, otp, app_html, lang_name, iso="", groups=None):
    """OTP GROUPS: ONLY the OTPs that arrive in the bot, compact style (no console):
       🇨🇲 CM | 📘 237TGZ936 | 💬 English   + one copy button with the OTP."""
    groups = list(bot_settings.get("fw_groups", []) if groups is None else groups)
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

def _forward_to_groups(display_msg, otp):
    """Kept for compatibility: sends an already-built text to every forward group."""
    _forward_card_to_groups(display_msg, otp)

def _handle_sms_item(item):
    num = _digits(item.get("number"))
    if not num:
        return
    msg_text = str(item.get("message", ""))
    provider = str(item.get("provider") or "")
    item_rng = str(item.get("range") or "").strip()
    try:
        _traffic_note(provider or "stex", num, msg_text, item.get("time"), rng=item_rng)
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
            api_on_otp(num, owner_id, otp, msg_text, app_name, provider, rng=item_rng)
        except Exception as api_exc:
            print(f"API OTP hook error: {api_exc}")
    elif _is_facebook_hit(app_name, msg_text):
        try:
            hit_rng = _clean_rid(item_rng) or _fw_range_from_number(num)
            if provider == "mk":
                d_rng = re.sub(r"\D", "", _mk_range_of(hit_rng) if _is_mk_range(hit_rng) else hit_rng)
                hit_rng = f"RC-{d_rng}" if d_rng else f"RC-{num[:8]}"
            hit_ts = int(float(item.get("time") or 0)) or int(time.time() * 1000)
            with _api_lock:
                api_hits.appendleft({
                    "range": hit_rng,
                    "sid": str(app_name).title(),
                    "message": re.sub(r"\d{4,}", lambda m: "*" * len(m.group(0)), str(msg_text)),
                    "time": hit_ts,
                    "provider": provider or "stex",
                })
        except Exception:
            pass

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
    _ogc = _owner_agent_cfg(owner_id) if owner_id is not None else None
    _rg_ = _ogc.get("range_groups", []) if _ogc is not None else None
    _fg_ = _ogc.get("fw_groups", []) if _ogc is not None else None
    threading.Thread(target=_forward_card_to_groups, args=(fw_card, otp, _rg_), daemon=True).start()
    threading.Thread(target=_forward_otp_groups, args=(display_num, otp, prem_app_html, lang_name, iso, _fg_), daemon=True).start()

    if owner_id is not None:
        inbox_msg = render_body_text(f"{get_flag_info_html(display_num)} {iso} | {prem_app_html} {display_num} | 💬 {lang_name}")
        inbox_kb = [[{"text": f"{otp}", "icon_custom_emoji_id": "5353022963132174959", "copy_text": {"text": otp}, "style": "success"}]]
        reward = (get_number_rate(num) if re.sub(r"\D", "", str(num)) in sl_assigned_numbers
                  else (float(bot_settings.get("otp_reward", 0.0)) if IS_CHILD else get_number_rate(num)))
        if reward > 0:
            update_balance(owner_id, reward)
            inbox_kb.append([{"text": f"Added {reward} tk", "icon_custom_emoji_id": "5420396762189831222", "callback_data": "ignore", "style": "primary"}])
        bump_otp_counters(owner_id)
        def _notify_and_persist(oid=owner_id, msg=inbox_msg, kb=inbox_kb):
            try:
                send_message(oid, msg, reply_markup={"inline_keyboard": kb})
            except Exception as _se:
                print(f"inbox send error: {_se}")
            try:
                pay_referral_commission(oid)
            except Exception:
                pass
            try:
                save_db()
            except Exception:
                pass
        threading.Thread(target=_notify_and_persist, daemon=True).start()
    else:
        threading.Thread(target=save_db, daemon=True).start()

def _poll_stex_key(api_key):
    if _is_stex_console_only():
        return
    try:
        res = stex_http.get(f"{STEX_BASE_URL}/success-otp", headers={"mauthapi": api_key}, timeout=(2, 4))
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

# ==========================================
# 🌐 NEXOR PROVIDER  (numbers are uploaded as a file; OTP is read from
# GET https://nexor-iprn.com/api/sms/message?number=...  with a Bearer key)
# ==========================================
NEXOR_BASE_URL = os.environ.get("NEXOR_BASE_URL", "https://nexor-iprn.com").rstrip("/")
NEXOR_POLL_INTERVAL = 1.5
NEXOR_ACTIVE_TTL = 15 * 60       # keep polling a number for 15 minutes after it was given out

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

def _parse_iso_ms(value):
    try:
        v = str(value).replace("Z", "+00:00")
        return int(datetime.fromisoformat(v).timestamp() * 1000)
    except Exception:
        return int(time.time() * 1000)

def _nexor_keys_for(uid):
    a = _agent_of_user(uid) if uid is not None else None
    ks = a.get("cfg", {}).get("api_keys", {}).get("nexor", []) if a else []
    return list(ks) if ks else list(bot_settings.get("nexor_keys", []))

def _poll_nexor_number(digits):
    meta = nexor_assigned.get(digits)
    if not meta:
        return
    assigned_ms = int(float(meta.get("time", 0)) * 1000)
    for key in _nexor_keys_for(meta.get("uid")):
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
        # 401 / 403 -> try the next key

def nexor_listener():
    while True:
        t0 = time.time()
        try:
            if (bot_settings.get("nexor_keys") or _all_keys("nexor")) and nexor_assigned:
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
        time.sleep(max(0.1, NEXOR_POLL_INTERVAL - (time.time() - t0)))

# ==========================================
# 📡 IVAS PROVIDER (ivasms.com panel)
# The panel has a login Captcha / Cloudflare check and no API, so the bot never
# logs in itself.  IVMS_bot.py runs in a real browser (you pass the Captcha once),
# reads the live SMS table and POSTs every row to  <bot>/ivas/push  with the push key.
# From there the row follows the normal path: owner inbox + reward (IVAS rate)
# and the forward groups card.
# ==========================================
IVAS_ASSIGN_TTL = 60 * 60

def _ivas_key():
    k = str(bot_settings.get("ivas_key") or "").strip()
    if not k:
        k = secrets.token_hex(12)
        bot_settings["ivas_key"] = k
        save_db()
    return k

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

def global_sms_listener():
    while True:
        t0 = time.time()
        try:
            if not _is_stex_console_only():
                keys = _all_keys("stex")
                futs = [_poll_pool.submit(_poll_stex_key, k) for k in keys]   # all keys in PARALLEL
                for f in futs:
                    try:
                        f.result(timeout=15)
                    except Exception:
                        pass
        except Exception as e:
            print(f"Listener error: {e}")
        time.sleep(max(0.5 if _is_stex_console_only() else 0.05, POLL_INTERVAL - (time.time() - t0)))

# ==========================================
# 🌐 USER API SYSTEM (StexSMS-style HTTP API, one key per user)
# Numbers come from the admin's StexSMS keys for the ranges the admin added
# under  Admin Panel -> API Range  (separate from the bot's service system).
# The OTP reward of the range is credited to the user whose key took the
# number, and the number + OTP also appear in that user's bot inbox.
# ==========================================
import secrets
import ipaddress
import socket
from collections import deque
from urllib.parse import urlparse
from requests.adapters import HTTPAdapter
from flask import request, jsonify

API_NUMBER_TTL = 30 * 60        # seconds a number stays linked to the user
API_LONGPOLL_MAX = 30           # max seconds for /otp?wait=
_api_lock = threading.RLock()
_otp_cv = threading.Condition()
api_key_index = {}              # api_key -> user_id
api_hits = deque(maxlen=500)    # recent hits for /console

# keep-alive pool to Stex => the fastest possible getnum
stex_http = requests.Session()
stex_http.mount("https://", HTTPAdapter(pool_connections=8, pool_maxsize=256))
try:
    health_check_web.json.sort_keys = False      # keep meta -> data -> message -> rid order (same as provider)
except Exception:
    health_check_web.config["JSON_SORT_KEYS"] = False

def stex_fetch(rid):
    """Take ONE number for `rid` from the provider keys. Disabled when stex_console_only=True."""
    if _is_stex_console_only():
        return None, None
    rid = _clean_rid(rid)
    if not rid:
        return None, None
    keys = _keys_now("stex")
    if not keys:
        _stex_note_error(rid, "No Stex API key configured in bot settings")
        return None, None
    keys = [str(k).strip().strip("'\"") for k in keys if str(k).strip().strip("'\"")]
    random.shuffle(keys)
    for k in keys:
        try:
            r = stex_http.post(f"{STEX_BASE_URL}/getnum", json={"rid": str(rid)},
                               headers={"mauthapi": k, "Content-Type": "application/json"}, timeout=(4, 10))
            try:
                rd = r.json()
            except Exception:
                _stex_note_error(rid, f"HTTP {r.status_code}: {r.text[:100]}")
                continue

            meta = rd.get("meta") if isinstance(rd, dict) and isinstance(rd.get("meta"), dict) else {}
            code = meta.get("code") or (rd.get("code") if isinstance(rd, dict) else r.status_code)
            msg = meta.get("message") or (rd.get("message") if isinstance(rd, dict) else "")

            d = rd.get("data") if isinstance(rd, dict) else None
            if isinstance(d, list) and d and isinstance(d[0], dict):
                d = d[0]
            if not isinstance(d, dict):
                d = rd if isinstance(rd, dict) else {}

            num = ""
            if isinstance(d, dict):
                num = (
                    str(d.get("no_plus_number") or "").replace("+", "").strip()
                    or str(d.get("national_number") or "").replace("+", "").strip()
                    or str(d.get("number") or "").replace("+", "").strip()
                    or str(d.get("full_number") or "").replace("+", "").strip()
                    or str(d.get("phone") or "").replace("+", "").strip()
                )

            if num:
                if not d.get("country"):
                    iso = _sl_iso_for_rid(num[:6])
                    if iso:
                        d["country"] = iso
                return num, d
            else:
                err_text = msg or (f"code {code}" if code else "empty response")
                _stex_note_error(rid, f"Key {k[:8]}...: {err_text}")
        except Exception as ex:
            _stex_note_error(rid, f"Key {k[:8]}... error: {ex}")
            continue
    return None, None

def fetch_number(rid):
    """ONE entry point for the bot AND the user API.
    RC- range (e.g. RC-23276345) -> MK Network only.
    SL range (e.g. SLVN-ETH-3)   -> SL provider only.
    Digit range (e.g. 251922)    -> StexSMS only.
    -> (no_plus_number, provider_data) or (None, None)."""
    raw_rid = rid
    rid = _clean_rid(rid)
    if not rid:
        return None, None
    if _is_mk_range(rid):
        return mk_fetch(rid, raw_rid=raw_rid)
    if _is_sl_range(rid):
        return sl_fetch(rid)
    return stex_fetch(rid)

# ==========================================
# 🌐 SL PROVIDER  (SL Virtual Number Developer API)
# Same role as StexSMS: gives numbers for a range prefix and delivers OTPs.
# Auth: X-API-KEY header.  Rent: POST /api/v1/developer/rent
# OTPs: GET /api/v1/developer/otp-monitor  (bulk, polled by sl_listener)
# The bot's own user API / docs are NOT affected by this provider.
# ==========================================
SL_BASE_URL = os.environ.get("SL_BASE_URL", "http://slvirtualnumber.com").rstrip("/")
SL_POLL_INTERVAL = 0.8
SL_MONITOR_LIMIT = 100

def _sl_iso_for_rid(rid):
    """Country ISO (e.g. 'ET') for a range prefix, using the bot's dial-code table."""
    d = re.sub(r"\D", "", str(rid or ""))
    for code in sorted(bot_settings.get("premium_flags", {}).keys(), key=len, reverse=True):
        if d.startswith(code):
            return str((bot_settings["premium_flags"][code] or {}).get("iso", "")).upper()
    return ""

# ISO3 (as used in SL range names, e.g. SLVN-ITA-1) -> ISO2 country code
_ISO3_TO_2 = {
 "AFG":"AF","ALB":"AL","DZA":"DZ","AND":"AD","AGO":"AO","ARG":"AR","ARM":"AM","AUS":"AU","AUT":"AT","AZE":"AZ",
 "BHR":"BH","BGD":"BD","BLR":"BY","BEL":"BE","BEN":"BJ","BTN":"BT","BOL":"BO","BIH":"BA","BWA":"BW","BRA":"BR",
 "BRN":"BN","BGR":"BG","BFA":"BF","BDI":"BI","KHM":"KH","CMR":"CM","CAN":"CA","CAF":"CF","TCD":"TD","CHL":"CL",
 "CHN":"CN","COL":"CO","COG":"CG","COD":"CD","CRI":"CR","CIV":"CI","HRV":"HR","CUB":"CU","CYP":"CY","CZE":"CZ",
 "DNK":"DK","DOM":"DO","ECU":"EC","EGY":"EG","SLV":"SV","EST":"EE","ETH":"ET","FIN":"FI","FRA":"FR","GAB":"GA",
 "GMB":"GM","GEO":"GE","DEU":"DE","GHA":"GH","GRC":"GR","GTM":"GT","GIN":"GN","GUY":"GY","HTI":"HT","HND":"HN",
 "HKG":"HK","HUN":"HU","ISL":"IS","IND":"IN","IDN":"ID","IRN":"IR","IRQ":"IQ","IRL":"IE","ISR":"IL","ITA":"IT",
 "JAM":"JM","JPN":"JP","JOR":"JO","KAZ":"KZ","KEN":"KE","KWT":"KW","KGZ":"KG","LAO":"LA","LVA":"LV","LBN":"LB",
 "LSO":"LS","LBR":"LR","LBY":"LY","LTU":"LT","LUX":"LU","MAC":"MO","MDG":"MG","MWI":"MW","MYS":"MY","MDV":"MV",
 "MLI":"ML","MLT":"MT","MRT":"MR","MUS":"MU","MEX":"MX","MDA":"MD","MNG":"MN","MNE":"ME","MAR":"MA","MOZ":"MZ",
 "MMR":"MM","NAM":"NA","NPL":"NP","NLD":"NL","NZL":"NZ","NIC":"NI","NER":"NE","NGA":"NG","MKD":"MK","NOR":"NO",
 "OMN":"OM","PAK":"PK","PSE":"PS","PAN":"PA","PNG":"PG","PRY":"PY","PER":"PE","PHL":"PH","POL":"PL","PRT":"PT",
 "PRI":"PR","QAT":"QA","ROU":"RO","RUS":"RU","RWA":"RW","SAU":"SA","SEN":"SN","SRB":"RS","SLE":"SL","SGP":"SG",
 "SVK":"SK","SVN":"SI","SOM":"SO","ZAF":"ZA","KOR":"KR","SSD":"SS","ESP":"ES","LKA":"LK","SDN":"SD","SUR":"SR",
 "SWE":"SE","CHE":"CH","SYR":"SY","TWN":"TW","TJK":"TJ","TZA":"TZ","THA":"TH","TGO":"TG","TTO":"TT","TUN":"TN",
 "TUR":"TR","TKM":"TM","UGA":"UG","UKR":"UA","ARE":"AE","GBR":"GB","USA":"US","URY":"UY","UZB":"UZ","VEN":"VE",
 "VNM":"VN","YEM":"YE","ZMB":"ZM","ZWE":"ZW"
}

def _sl_iso_from_name(rid):
    """SLVN-ITA-1 -> 'IT' (empty if the name has no known ISO3 part)."""
    for part in re.split(r"[-_:.]", str(rid or "").upper()):
        if part in _ISO3_TO_2:
            return _ISO3_TO_2[part]
    return ""

SL_LAST_ERROR = {"time": 0, "rid": "", "msg": ""}

def _sl_note_error(rid, msg):
    SL_LAST_ERROR.update({"time": time.time(), "rid": str(rid), "msg": str(msg)[:300]})
    print(f"SL rent error [{rid}]: {msg}")

def _sl_err_text():
    if not SL_LAST_ERROR.get("time"):
        return ""
    ago = int(time.time() - SL_LAST_ERROR["time"])
    return f"\n\n⚠️ <b>Last SL error</b> ({ago}s ago)\nRange: <code>{html.escape(SL_LAST_ERROR['rid'])}</code>\n<code>{html.escape(SL_LAST_ERROR['msg'])}</code>"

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

_SL_WORKING = {"idx": None}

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
    keys = _keys_now("sl")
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
            keys = _all_keys("sl")
            futs = [_poll_pool.submit(_poll_sl_key, k) for k in keys]      # all keys in PARALLEL
            for f in futs:
                try:
                    f.result(timeout=20)
                except Exception:
                    pass
        except Exception as e:
            print(f"SL listener error: {e}")
        time.sleep(max(0.1, SL_POLL_INTERVAL - (time.time() - t0)))

# ==========================================
# 🌐 MK NETWORK PROVIDER  (MK NETWORK API v3)
# Same role as StexSMS: gives numbers for a range and delivers OTPs.
# Used ONLY when the API range starts with  RC-  (example RC-23276345).
# Auth : header  mknetwork-key: <key>
# Rent : POST /getnum/number   {"range": "23276345XXX"}   -> data.request_id (number lives 15 min)
# OTP  : POST /check/status    {"request_ids": [..]} (max 100) -> polled by mk_listener every 3s
# The bot's own user API / docs are NOT affected by this provider.
# ==========================================
MK_BASE_URL = os.environ.get("MK_BASE_URL", "https://v1mknetwork.com/api/v3/public").rstrip("/")
MK_POLL_INTERVAL = 3.0         # MK API v3 guide: poll /check/status every 3-5s
MK_NUMBER_TTL = 15 * 60
_mk_lock = threading.Lock()
_mk_cache = {}
_mk_rate_limited_until = 0.0
MK_LAST_ERROR = {"time": 0, "rid": "", "msg": ""}

def _mk_note_error(rid, msg):
    MK_LAST_ERROR.update({"time": time.time(), "rid": str(rid), "msg": str(msg)[:300]})
    print(f"MK error [{rid}]: {msg}")

def _mk_err_text():
    if not MK_LAST_ERROR.get("time"):
        return ""
    ago = int(time.time() - MK_LAST_ERROR["time"])
    return f"\n\n⚠️ <b>Last MK error</b> ({ago}s ago)\nRange: <code>{html.escape(MK_LAST_ERROR['rid'])}</code>\n<code>{html.escape(MK_LAST_ERROR['msg'])}</code>"

def _mk_headers(key):
    return {
        "mknetwork-key": str(key or "").strip().strip("'\""),
        "Content-Type": "application/json",
        "Accept": "application/json",
        "User-Agent": "Mozilla/5.0"
    }

def _mk_ok_payload(http_code, rd):
    if http_code not in (200, 201) or not isinstance(rd, dict):
        return False
    meta = rd.get("meta") if isinstance(rd.get("meta"), dict) else {}
    mcode = meta.get("code")
    mstat = str(meta.get("status", "")).strip().lower()
    rstat = str(rd.get("status", "")).strip().lower()
    if mstat in ("error", "fail", "false") or rstat in ("error", "fail", "false"):
        return False
    if mcode in (200, 201, "200", "201"):
        return True
    if rd.get("success") is True or rstat in ("ok", "success") or mstat in ("ok", "success"):
        return True
    return mcode is None and bool(rd.get("data"))

def _mk_range_candidates(rng, raw_rid=None):
    cands = []
    compact = re.sub(r"\s+", "", str(raw_rid or "")).replace("+", "")
    m_x = re.search(r"(?i)x+$", compact)
    if m_x:
        cands.append(rng + m_x.group(0).upper())
    for c in (rng + "XXX", rng):
        if c not in cands:
            cands.append(c)
    return cands

def _mk_get(path, params=None, ttl=5, key=None):
    """Cached GET on MK Network API v3 (/whoami, /access_list, /radar) with HTTP 429 backoff."""
    global _mk_rate_limited_until
    now = time.time()
    p_key = (path.lstrip("/"), tuple(sorted((params or {}).items())))
    if key is None and ttl > 0:
        c = _mk_cache.get(p_key)
        if c and now - c[0] < ttl:
            return c[1], True
    if now < _mk_rate_limited_until:
        c = _mk_cache.get(p_key) if key is None else None
        return (c[1], True) if c else (None, False)
    keys = [key] if key else _keys_now("mk")
    if not keys:
        return None, False
    if key is None:
        random.shuffle(keys)
    url = f"{MK_BASE_URL}/{path.lstrip('/')}"
    for k in keys:
        try:
            r = stex_http.get(url, params=params, headers=_mk_headers(k), timeout=(4, 10))
            try:
                rd = r.json()
            except Exception:
                _mk_note_error(path, f"HTTP {r.status_code}, not JSON: {r.text[:150]}")
                continue
            if r.status_code == 429:
                _mk_rate_limited_until = time.time() + 10.0
                msg = (rd.get("message") if isinstance(rd, dict) else "") or "rate limited"
                _mk_note_error(path, f"HTTP 429: {msg}")
                break
            if r.status_code in (401, 403):
                msg = (rd.get("message") if isinstance(rd, dict) else "") or r.text[:150]
                _mk_note_error(path, f"HTTP {r.status_code} key rejected: {msg}")
                continue
            if _mk_ok_payload(r.status_code, rd):
                data_obj = rd.get("data")
                if data_obj is None:
                    data_obj = rd
                if key is None and ttl > 0:
                    _mk_cache[p_key] = (time.time(), data_obj)
                return data_obj, False
            msg = (rd.get("message") if isinstance(rd, dict) else "") or str(rd)[:150]
            _mk_note_error(path, f"HTTP {r.status_code}: {msg}")
        except Exception as e:
            _mk_note_error(path, f"{type(e).__name__}: {e}")
            continue
    c = _mk_cache.get(p_key) if key is None else None
    return (c[1], True) if c else (None, False)

def _mk_whoami(key=None):
    data_obj, _ = _mk_get("whoami", ttl=0 if key else 60, key=key)
    return data_obj if isinstance(data_obj, dict) else None

def _mk_extract_items(data_obj, keys):
    if isinstance(data_obj, list):
        return data_obj
    if isinstance(data_obj, dict):
        for k in keys:
            val = data_obj.get(k)
            if isinstance(val, list):
                return val
    return []

def _mk_normalize_range(raw, suffix_xxx=False):
    s = re.sub(r"\s+", "", str(raw or "")).replace("+", "")
    s = re.sub(r"(?i)^rc-", "", s)
    m_pre = re.match(r"^(\d+)[xX\*]+", s)
    if m_pre:
        dg = m_pre.group(1)
    else:
        dg = re.sub(r"\D", "", s)
        if len(dg) > 10:
            dg = dg[:8]
    if not dg:
        return ""
    return f"RC-{dg}" + ("XXX" if suffix_xxx else "")

def _mk_parse_iso_ms(v):
    sv = str(v or "").strip()
    if not sv:
        return 0
    if sv.isdigit():
        iv = int(sv)
        return iv * 1000 if 0 < iv < 1_000_000_000_000 else iv
    try:
        from datetime import timezone as _mk_tz
        if "T" in sv or sv.endswith("Z") or (len(sv) > 10 and "+" in sv[10:]):
            dt = datetime.fromisoformat(sv.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=_mk_tz.utc)
            return int(dt.timestamp() * 1000)
        dt = datetime.strptime(sv[:19], "%Y-%m-%d %H:%M:%S").replace(tzinfo=_mk_tz.utc)
        return int(dt.timestamp() * 1000)
    except Exception:
        return 0

def _mk_access_is_fb(it):
    if not isinstance(it, dict):
        return False
    if it.get("all_platforms") is True:
        return True
    plats = it.get("supported_platforms")
    if not plats:
        return True
    if isinstance(plats, str):
        plats = [plats]
    for p in plats:
        pl = str(p or "").strip().lower()
        if "facebook" in pl or "meta" in pl or "messenger" in pl or pl == "fb":
            return True
    return False

def _mk_radar_ts_ms(it):
    for k in ("received_at_iso", "receivedAt", "timestamp_iso", "created_at_iso"):
        v = it.get(k)
        if v:
            ts = _mk_parse_iso_ms(v)
            if ts > 0:
                return ts
    for k in ("time", "timestamp", "received_at", "created_at", "updated_at"):
        v = it.get(k)
        if v is None or v == "":
            continue
        if isinstance(v, (int, float)):
            iv = int(v)
            return iv * 1000 if 0 < iv < 1_000_000_000_000 else iv
        ts = _mk_parse_iso_ms(v)
        if ts > 0:
            return ts
    return int(time.time() * 1000)

def _mk_access_list(limit=200, ttl=60):
    try:
        lim = max(1, min(int(limit), 500))
    except Exception:
        lim = 200
    data_obj, _ = _mk_get("access_list", {"limit": lim}, ttl=ttl)
    if data_obj is None:
        return []
    return _mk_extract_items(data_obj, ("items", "ranges", "access_list", "results", "list", "data"))

def _mk_radar(limit=100, ttl=3, charts=False):
    try:
        lim = max(1, min(int(limit), 200))
    except Exception:
        lim = 100
    params = {"limit": lim}
    if charts:
        params["charts"] = "true"
    data_obj, cached = _mk_get("radar", params, ttl=ttl)
    if data_obj is None:
        return [], False
    return _mk_extract_items(data_obj, ("items", "hits", "radar", "traffic", "results", "messages", "list", "data")), cached

def _mk_radar_row(it):
    if not isinstance(it, dict):
        return None
    raw_rng = (
        it.get("phone_range")
        or it.get("range")
        or it.get("range_prefix")
        or it.get("rangePrefix")
        or it.get("prefix")
        or it.get("pattern")
        or it.get("rid")
        or it.get("masked_number")
        or it.get("maskedNumber")
        or it.get("number")
        or ""
    )
    rng_clean = _mk_normalize_range(raw_rng, suffix_xxx=False)
    rng_disp = _mk_normalize_range(raw_rng, suffix_xxx=True)
    sid = str(it.get("service") or it.get("sid") or it.get("app") or it.get("sender") or "").strip()
    otp = str(it.get("otp_code") or it.get("otpCode") or it.get("otp") or it.get("code") or "").strip()
    msg = str(
        it.get("full_sms")
        or it.get("message")
        or it.get("raw_snippet")
        or it.get("rawSnippet")
        or it.get("sms")
        or it.get("text")
        or ""
    ).strip()
    if not msg and otp:
        msg = f"Facebook code: {otp}" if _is_facebook_hit(sid, "") else otp
    ts_ms = _mk_radar_ts_ms(it)
    dedupe_key = str(
        it.get("sms_id")
        or it.get("id")
        or it.get("request_id")
        or f"{rng_clean}|{sid}|{ts_ms // 1000}|{otp}|{msg[:32]}"
    )
    country = str(it.get("country") or "").strip()
    operator = str(it.get("operator") or "").strip()
    return {
        "range": rng_clean,
        "range_display": rng_disp,
        "sid": sid,
        "otp": otp,
        "message": msg,
        "time": ts_ms,
        "key": dedupe_key,
        "country": country,
        "operator": operator,
        "masked_number": str(it.get("masked_number") or it.get("maskedNumber") or it.get("number") or ""),
    }

def mk_fetch(rid, raw_rid=None):
    """Take ONE number for `RC-<digits>` from the MK keys. -> (no_plus_number, provider_data) or (None, None)."""
    global _mk_rate_limited_until
    rng = re.sub(r"\D", "", _mk_range_of(rid))
    if not rng:
        _mk_note_error(rid, "empty range after RC-")
        return None, None
    keys = _keys_now("mk")
    if not keys:
        _mk_note_error(rid, "no MK API key added")
        return None, None
    if time.time() < _mk_rate_limited_until:
        _mk_note_error(rid, "MK rate limit cooldown active")
        return None, None
    cands = _mk_range_candidates(rng, raw_rid=raw_rid)
    random.shuffle(keys)
    for k in keys:
        for mk_range_val in cands:
            try:
                r = stex_http.post(
                    f"{MK_BASE_URL}/getnum/number",
                    json={"range": mk_range_val},
                    headers=_mk_headers(k),
                    timeout=(4, 12)
                )
                try:
                    rd = r.json()
                except Exception:
                    _mk_note_error(rid, f"HTTP {r.status_code}, not JSON: {r.text[:150]}")
                    break
                if r.status_code in (401, 403):
                    msg = (rd.get("message") if isinstance(rd, dict) else "") or r.text[:150]
                    _mk_note_error(rid, f"HTTP {r.status_code} key rejected: {msg}")
                    break
                if r.status_code == 429:
                    _mk_rate_limited_until = time.time() + 10.0
                    msg = (rd.get("message") if isinstance(rd, dict) else "") or "rate limited"
                    _mk_note_error(rid, f"HTTP 429: {msg}")
                    break
                if _mk_ok_payload(r.status_code, rd):
                    d = rd.get("data")
                    if isinstance(d, list) and d:
                        d = d[0]
                    if not isinstance(d, dict):
                        d = rd
                    num = re.sub(
                        r"\D",
                        "",
                        str(
                            d.get("full_number")
                            or d.get("number")
                            or d.get("no_plus_number")
                            or d.get("phone")
                            or d.get("phone_number")
                            or d.get("phoneNumber")
                            or d.get("msisdn")
                            or ""
                        ),
                    )
                    req_id = str(
                        d.get("request_id")
                        or d.get("id")
                        or d.get("req_id")
                        or d.get("order_id")
                        or (rd.get("request_id") if isinstance(rd, dict) else "")
                        or ""
                    )
                    if num:
                        clean_rc_rid = _clean_rid(rid)
                        if req_id:
                            with _mk_lock:
                                mk_requests[req_id] = {
                                    "number": num,
                                    "key": k,
                                    "range": mk_range_val,
                                    "rid": clean_rc_rid,
                                    "time": time.time(),
                                    "seen": [],
                                }
                        national = num
                        for code in sorted(bot_settings.get("premium_flags", {}).keys(), key=len, reverse=True):
                            if num.startswith(code):
                                national = num[len(code):]
                                break
                        op = str(d.get("operator") or "")
                        return num, {
                            "national_number": national,
                            "country": d.get("country", ""),
                            "operator": "" if op.lower() == "other" else op,
                            "service": "",
                            "request_id": req_id,
                        }
                err_txt = (rd.get("message") if isinstance(rd, dict) else "") or str(rd)[:200]
                _mk_note_error(rid, f"HTTP {r.status_code} ({mk_range_val}) -> {err_txt}")
                low_err = str(err_txt).lower()
                if r.status_code in (400, 404, 422) or any(w in low_err for w in ("range", "format", "invalid", "not found")):
                    continue
                break
            except Exception as e:
                _mk_note_error(rid, f"{type(e).__name__}: {e}")
                break
    return None, None

def _mk_ts_ms(m):
    v = m.get("received_at_iso") or m.get("receivedAt")
    if v:
        return _parse_iso_ms(v)
    try:
        from datetime import timezone as _mk_tz
        dt = datetime.strptime(str(m.get("received_at") or ""), "%Y-%m-%d %H:%M:%S").replace(tzinfo=_mk_tz.utc)
        return int(dt.timestamp() * 1000)
    except Exception:
        return int(time.time() * 1000)

def _poll_mk_batch(api_key, ids):
    global _mk_rate_limited_until
    if time.time() < _mk_rate_limited_until:
        return
    try:
        r = stex_http.post(
            f"{MK_BASE_URL}/check/status",
            json={"request_ids": [int(i) if str(i).isdigit() else i for i in ids]},
            headers=_mk_headers(api_key),
            timeout=(4, 12),
        )
        if r.status_code == 429:
            _mk_rate_limited_until = time.time() + 10.0
            _mk_note_error("check/status", "HTTP 429 rate limit hit; backing off 10s")
            return
        rd = r.json()
    except Exception:
        return
    if not _mk_ok_payload(r.status_code, rd):
        return
    data_obj = rd.get("data")
    if isinstance(data_obj, list):
        results = data_obj
    elif isinstance(data_obj, dict):
        results = data_obj.get("results") or data_obj.get("items") or []
    else:
        results = []
    for res in results:
        if not isinstance(res, dict):
            continue
        rid_ = str(res.get("request_id") or res.get("id") or res.get("req_id") or "")
        with _mk_lock:
            entry = mk_requests.get(rid_)
        if entry is None:
            continue
        msgs = res.get("messages") or res.get("sms") or res.get("otps") or []
        if not msgs and (res.get("otp_code") or res.get("otp") or res.get("full_sms") or res.get("message")):
            msgs = [{
                "sms_id": f"{rid_}-{res.get('otp_code') or res.get('otp') or '1'}",
                "otp_code": res.get("otp_code") or res.get("otp") or "",
                "full_sms": res.get("full_sms") or res.get("message") or "",
                "received_at_iso": res.get("received_at_iso") or "",
                "seq": 1,
            }]
        for m in sorted(msgs, key=lambda x: x.get("seq", 0)):          # oldest first
            text = str(
                m.get("full_sms")
                or m.get("message")
                or m.get("sms")
                or m.get("text")
                or m.get("body")
                or m.get("otp_code")
                or m.get("otp")
                or m.get("code")
                or ""
            )
            sid = str(m.get("sms_id") or m.get("id") or m.get("message_id") or "")
            if not sid and text:
                sid = f"{rid_}-{hashlib.sha1(text.encode('utf-8', 'ignore')).hexdigest()[:10]}"
            with _mk_lock:
                seen_list = entry.setdefault("seen", [])
                already_seen = not sid or sid in seen_list
            if already_seen:
                continue
            if text:
                try:
                    entry_rid = str(entry.get("rid") or "").strip()
                    if not entry_rid:
                        er = re.sub(r"\D", "", str(entry.get("range") or ""))
                        entry_rid = f"RC-{er}" if er else ""
                    _handle_sms_item({
                        "number": entry["number"],
                        "message": text,
                        "time": _mk_ts_ms(m),
                        "otp_id": f"MK{sid}",
                        "provider": "mk",
                        "range": entry_rid,
                    })
                except Exception as e:
                    print(f"MK item error: {e}")
                    continue
            with _mk_lock:
                entry.setdefault("seen", []).append(sid)
        if str(res.get("status", "")).lower() in ("expired", "not_found", "cancelled"):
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
        time.sleep(max(0.1, MK_POLL_INTERVAL - (time.time() - t0)))

_prov_cache = {}
def _provider_get(path, ttl):
    """Cached GET on the provider (liveaccess / console). -> (data, from_cache) or (None, False)."""
    now = time.time()
    c = _prov_cache.get(path)
    if c and now - c[0] < ttl:
        return c[1], True
    keys = [str(k).strip().strip("'\"") for k in bot_settings.get("stex_keys", []) if str(k).strip().strip("'\"")]
    random.shuffle(keys)
    for k in keys:
        try:
            r = stex_http.get(f"{STEX_BASE_URL}/{path}", headers={"mauthapi": k}, timeout=(3, 6))
            rd = r.json()
            if (rd.get("meta") or {}).get("code") == 200 and isinstance(rd.get("data"), dict):
                _prov_cache[path] = (now, rd["data"])
                return rd["data"], False
        except Exception:
            continue
    return (c[1], True) if c else (None, False)


# ==========================================
# 📡 CONSOLE -> FORWARD GROUPS
# Every new hit of the provider /console feed (range, sid, message) is sent to the
# forward groups in the same "New Otp receive" card.  Hits that exist when the bot
# starts are only remembered (never replayed).
# ==========================================
FW_CONSOLE_POLL = 2.0
_fw_console_seen = {}          # key -> time
_fw_console_ready = False
_fw_console_q = None

def _fw_console_sender():
    while True:
        card, otp = _fw_console_q.get()
        try:
            _forward_card_to_groups(card, otp)
        except Exception as ex:
            print(f"console forward send error: {ex}")
        time.sleep(0.4)        # stay under Telegram's per-group rate limit

def _fw_console_tick():
    global _fw_console_ready
    data, from_cache = _provider_get("console", 1)
    if data is None or from_cache:
        return
    hits = data.get("hits") or []
    now = time.time()
    first_run = not _fw_console_ready
    enabled = bool(bot_settings.get("fw_console", True)) and bool(bot_settings.get("range_groups"))
    for h in reversed(hits):                              # oldest first
        try:
            rng = str(h.get("range", "")).strip()
            sid = str(h.get("sid", "")).strip()
            msg = str(h.get("message", ""))
            key = (rng, sid, str(h.get("time", "")), msg)
            if key in _fw_console_seen:
                continue
            _fw_console_seen[key] = now
            if first_run or not enabled:
                continue
            otp = extract_otp_code(msg)
            if not otp:
                m = re.search(r"\d{3,8}", msg)
                otp = m.group(0) if m else "-"
            otp = str(otp)
            if _fw_seen(otp):                             # the bot already forwarded this OTP
                continue
            _fw_mark(otp)
            svc, svc_emoji = sid, ""
            try:
                svc, svc_emoji = get_service_info_html(sid, msg)
            except Exception:
                pass
            if _fw_console_q.qsize() < 200:
                _fw_console_q.put((build_fw_card(svc or sid, rng, otp, msg, svc_emoji, _fw_flag_for_range(rng)), otp))
        except Exception as ex:
            print(f"console hit error: {ex}")
    _fw_console_ready = True
    if len(_fw_console_seen) > 5000:
        for k in [k for k, t in _fw_console_seen.items() if now - t > 1800]:
            _fw_console_seen.pop(k, None)

FW_SL_CONSOLE_POLL = 3.0
_fw_sl_seen = {}
_fw_sl_ready = False
_fw_sl_last = 0.0

def _fw_sl_console_tick():
    """SL provider live-console (masked feed) -> forward groups, same card."""
    global _fw_sl_ready, _fw_sl_last
    if time.time() - _fw_sl_last < FW_SL_CONSOLE_POLL:
        return
    _fw_sl_last = time.time()
    keys = list(bot_settings.get("sl_keys", []))
    if not keys:
        return
    items = None
    for k in keys:
        try:
            r = stex_http.get(f"{SL_BASE_URL}/api/v1/developer/live-console", params={"limit": 50},
                              headers={"X-API-KEY": k}, timeout=(3, 8))
            rd = r.json()
            if str(rd.get("status", "")).lower() == "success":
                items = rd.get("data") or []
                break
        except Exception:
            continue
    if items is None:
        return
    now = time.time()
    first_run = not _fw_sl_ready
    enabled = bool(bot_settings.get("fw_console", True)) and bool(bot_settings.get("range_groups"))
    for it in sorted(items, key=lambda x: _parse_iso_ms(x.get("receivedAt"))):     # oldest first
        try:
            key = str(it.get("id") or (it.get("maskedNumber"), it.get("receivedAt")))
            if key in _fw_sl_seen:
                continue
            _fw_sl_seen[key] = now
            if first_run or not enabled:
                continue
            masked_num = str(it.get("maskedNumber", ""))
            if _fw_number_seen(masked_num):              # the bot already sent the real OTP of this number
                continue
            tag = str(it.get("tag") or "").strip()
            prefix = _digits(it.get("rangePrefix"))
            rng = tag or (prefix + "XXX" if prefix else "N/A")
            otp = str(it.get("otpCode") or "-")
            msg = str(it.get("rawSnippet") or "")
            sid = str(it.get("service") or "").strip()
            svc, svc_emoji = sid or "Unknown", ""
            try:
                svc, svc_emoji = get_service_info_html(sid, msg)
            except Exception:
                pass
            flag = ""
            try:
                iso = _sl_iso_from_name(tag) if tag else ""
                if iso:
                    flag = get_flag_info_html(iso)
                elif prefix:
                    flag = get_flag_info_html(prefix)
            except Exception:
                pass
            if not flag:
                flag = str(it.get("flag") or "🌍")
            if _fw_console_q.qsize() < 200:
                _fw_console_q.put((build_fw_card(svc or sid, rng, otp, msg, svc_emoji, flag), otp))
        except Exception as ex:
            print(f"SL console hit error: {ex}")
    _fw_sl_ready = True
    if len(_fw_sl_seen) > 3000:
        for k in [k for k, t in _fw_sl_seen.items() if now - t > 1800]:
            _fw_sl_seen.pop(k, None)

FW_MK_RADAR_POLL = 3.0
_fw_mk_seen = {}
_fw_mk_ready = False
_fw_mk_last = 0.0

def _fw_mk_radar_tick():
    """MK Network API v3 /radar (masked feed) -> forward groups, same card."""
    global _fw_mk_ready, _fw_mk_last
    if time.time() - _fw_mk_last < FW_MK_RADAR_POLL:
        return
    _fw_mk_last = time.time()
    if not _keys_now("mk"):
        return
    items, from_cache = _mk_radar(limit=100, ttl=3)
    if from_cache or not items:
        return
    now = time.time()
    first_run = not _fw_mk_ready
    enabled = bool(bot_settings.get("fw_console", True)) and bool(bot_settings.get("range_groups"))
    rows = [r for r in (_mk_radar_row(it) for it in items) if r]
    for row in sorted(rows, key=lambda x: x["time"]):          # oldest first
        try:
            key = row["key"]
            if key in _fw_mk_seen:
                continue
            _fw_mk_seen[key] = now
            if first_run or not enabled:
                continue
            if row["masked_number"] and _fw_number_seen(row["masked_number"]):
                continue
            rng = row["range_display"] or row["range"] or "RC-MK"
            otp = row["otp"] or extract_otp_code(row["message"]) or "-"
            msg = row["message"] or otp
            sid = row["sid"] or "Facebook"
            if otp and otp != "-" and _fw_seen(otp):
                continue
            if otp and otp != "-":
                _fw_mark(otp)
            svc, svc_emoji = sid, ""
            try:
                svc, svc_emoji = get_service_info_html(sid, msg)
            except Exception:
                pass
            flag = ""
            try:
                dg = re.sub(r"\D", "", row["range"])
                flag = _fw_flag_for_range(dg) if dg else get_flag_info_html(row["country"] or "")
            except Exception:
                pass
            if _fw_console_q.qsize() < 200:
                _fw_console_q.put((build_fw_card(svc or sid, rng, str(otp), msg, svc_emoji, flag or "🌍"), str(otp)))
        except Exception as ex:
            print(f"MK radar hit error: {ex}")
    _fw_mk_ready = True
    if len(_fw_mk_seen) > 3000:
        for k in [k for k, t in _fw_mk_seen.items() if now - t > 1800]:
            _fw_mk_seen.pop(k, None)

def console_forward_listener():
    global _fw_console_q
    import queue
    _fw_console_q = queue.Queue()
    threading.Thread(target=_fw_console_sender, daemon=True).start()
    while True:
        t0 = time.time()
        try:
            _fw_console_tick()
        except Exception as ex:
            print(f"Console forward listener error: {ex}")
        try:
            _fw_sl_console_tick()
        except Exception as ex:
            print(f"SL console forward error: {ex}")
        try:
            _fw_mk_radar_tick()
        except Exception as ex:
            print(f"MK radar forward error: {ex}")
        time.sleep(max(0.5, FW_CONSOLE_POLL - (time.time() - t0)))


# ==========================================
# 🔥 HIGH-TRAFFIC RANGES  (Stex + SL, per service e.g. Facebook)
# Stex  : live "console" hits of the provider (range + service) + our own OTP stream.
# SL    : every message of the SL otp-monitor (polled by sl_listener) is counted.
#         If SL gives no range tag in a message, the hit is matched to the SL ranges of the same country.
# A range is HIGH TRAFFIC when it got >= HIGH_TRAFFIC_MIN hits in the last TRAFFIC_WINDOW_MIN minutes.
# ==========================================
TRAFFIC_WINDOW_MIN = int(os.environ.get("TRAFFIC_WINDOW_MIN", "15"))
HIGH_TRAFFIC_MIN = int(os.environ.get("HIGH_TRAFFIC_MIN", "5"))
_traffic_log = {}               # (provider, digits, second) -> record
_traffic_lock = threading.Lock()

def _traffic_note(provider, number, message, ts=None, rng=""):
    dg = re.sub(r"\D", "", str(number or ""))
    if not dg:
        return
    try:
        ts = int(float(ts)) if ts else int(time.time() * 1000)
    except Exception:
        ts = int(time.time() * 1000)
    now_ms = int(time.time() * 1000)
    if now_ms - ts > TRAFFIC_WINDOW_MIN * 60 * 1000:
        return
    service = (detect_service(message) or "").upper()
    if not service:
        m_low = str(message or "").lower()
        if any(mk in m_low for mk in ("facebook", "fb-", "h29q+fsn4sr", "laz+nxcarlw", "jmnxnpjfprl", "m.facebook.com", "confirmation code", "password reset code")):
            service = "FACEBOOK"
    key = (provider, dg, ts // 1000)
    with _traffic_lock:
        if key in _traffic_log:
            return
        _traffic_log[key] = {"provider": provider, "number": dg, "service": service,
                             "iso": get_flag_and_code(dg)[1], "range": str(rng or ""), "time": ts}
        if len(_traffic_log) > 4000:
            cutoff = now_ms - TRAFFIC_WINDOW_MIN * 60 * 1000
            for k in [k for k, v in _traffic_log.items() if v["time"] < cutoff]:
                _traffic_log.pop(k, None)

def _traffic_records(provider, service):
    cutoff = int(time.time() * 1000) - TRAFFIC_WINDOW_MIN * 60 * 1000
    svc = str(service or "").upper()
    with _traffic_lock:
        return [dict(v) for v in _traffic_log.values()
                if v["provider"] in provider and v["time"] >= cutoff and (not svc or v["service"] == svc)]

def _is_facebook_hit(sid, msg=""):
    s = str(sid or "").strip().lower()
    m = str(msg or "").strip().lower()
    blocked = (
        "whatsapp", "whats app", "twitter", "x.com", "telegram", "instagram",
        "insta", "tiktok", "tik tok", "google", "gmail", "youtube", "imo",
        "apple", "microsoft", "yahoo", "viber", "snapchat", "discord", "binance",
        "uber", "amazon", "netflix", "paypal", "wechat", "line", "signal",
        "badoo", "tinder", "linkedin", "reddit", "pinterest", "shopify", "steam",
        "openai", "chatgpt", "naver", "kakao", "zalo", "vkontakte", "ok.ru"
    )
    if s and any(b in s for b in blocked):
        return False
    if m and any(b in m for b in blocked) and ("facebook" not in m and "fb-" not in m):
        return False
    if (
        "facebook" in s
        or s == "fb"
        or s.startswith("fb ")
        or s.startswith("fb-")
        or s.startswith("fb_")
        or "fblite" in s
        or "fb lite" in s
        or "messenger" in s
        or "meta" in s
    ):
        return True
    if not s or s in ("otp", "sms", "info", "verify", "auth", "service", "32665", "32664"):
        return any(
            marker in m
            for marker in (
                "facebook", "fb-", "fb ", "h29q+fsn4sr", "laz+nxcarlw",
                "jmnxnpjfprl", "m.facebook.com", "confirmation code", "password reset code"
            )
        )
    return False

def traffic_snapshot(service="facebook"):
    """-> list of {range, provider, hits, last_at, rate, high_traffic}, busiest first (Stex AND SL together)."""
    raw_svc = str(service or "").strip()
    svc = raw_svc.upper()
    fb_only = (not svc) or (svc in ("FACEBOOK", "FB")) or _is_facebook_hit(raw_svc)
    if not fb_only:
        return []
    svc = "FACEBOOK"
    cutoff = int(time.time() * 1000) - TRAFFIC_WINDOW_MIN * 60 * 1000
    rows = {}

    def add(provider, rng, n, last):
        k = (provider, rng)
        r = rows.setdefault(k, {"range": rng, "provider": provider, "hits": 0, "last_at": 0})
        r["hits"] += n
        r["last_at"] = max(r["last_at"], last)

    # ---- Stex: provider console hits (range + sid + time) ----
    got_console = False
    try:
        data, _ = _provider_get("console", 2)
        if data is not None and "hits" in data:
            got_console = True
            for h in data.get("hits", []):
                t = int(h.get("time", 0) or 0)
                if t < cutoff:
                    continue
                if fb_only:
                    if not _is_facebook_hit(h.get("sid", ""), h.get("message", "")):
                        continue
                elif svc and str(h.get("sid", "")).strip().upper() != svc:
                    continue
                rr = _clean_rid(h.get("range", ""))
                if rr:
                    add("stex", rr, 1, t)
    except Exception as e:
        print(f"traffic stex console error: {e}")
    if not got_console:                                   # fallback: our own Stex OTP stream (by country prefix)
        for rec in _traffic_records(("stex", "nexor"), svc):
            add("stex", rec["number"][:6], 1, rec["time"])
    # ---- Stex: live ranges that have no hit in the window still listed (hits 0) ----
    try:
        data, _ = _provider_get("liveaccess", 60)
        for sv in (data or {}).get("services", []):
            sv_sid = str(sv.get("sid", "")).strip()
            if fb_only:
                if not _is_facebook_hit(sv_sid):
                    continue
            elif svc and sv_sid.upper() != svc:
                continue
            for r in sv.get("ranges", []):
                rr = _clean_rid(r)
                if rr:
                    rows.setdefault(("stex", rr), {"range": rr, "provider": "stex", "hits": 0, "last_at": 0})
    except Exception:
        pass
    # ---- SL: counted from the SL otp-monitor stream ----
    sl_recs = _traffic_records(("sl",), svc)
    sl_names = list(bot_settings.get("sl_ranges", {}).keys())
    for rec in sl_recs:
        tag = rec["range"]
        if tag:
            add("sl", tag, 1, rec["time"])
            continue
        match = [n for n in sl_names if _sl_iso_from_name(n) and _sl_iso_from_name(n) == rec["iso"]]
        for n in match:
            add("sl", n, 1, rec["time"])
    for n in sl_names:
        rows.setdefault(("sl", n), {"range": n, "provider": "sl", "hits": 0, "last_at": 0})
    # ---- MK: RC- ranges from live /radar, /access_list, active requests, and config ----
    try:
        mk_radar_items, _ = _mk_radar(limit=100, ttl=3)
        for it in mk_radar_items:
            row = _mk_radar_row(it)
            if not row or not row["range"]:
                continue
            if row["time"] < cutoff:
                continue
            if fb_only and not _is_facebook_hit(row["sid"], row["message"]):
                continue
            add("mk", row["range"], 1, row["time"])
    except Exception as e:
        print(f"traffic MK radar error: {e}")
    try:
        for it in _mk_access_list(limit=200, ttl=60):
            if not isinstance(it, dict):
                continue
            if fb_only and not _mk_access_is_fb(it):
                continue
            raw_r = (
                it.get("phone_range")
                or it.get("range")
                or it.get("range_prefix")
                or it.get("prefix")
                or it.get("pattern")
                or it.get("rid")
                or ""
            )
            cr = _mk_normalize_range(raw_r, suffix_xxx=False)
            if cr:
                last_ms = _mk_parse_iso_ms(it.get("last_otp_received_at"))
                if not last_ms:
                    try:
                        ago_s = float(it.get("last_otp_seconds_ago") or 0)
                        if ago_s > 0:
                            last_ms = int((time.time() - ago_s) * 1000)
                    except Exception:
                        pass
                row_ref = rows.setdefault(("mk", cr), {"range": cr, "provider": "mk", "hits": 0, "last_at": last_ms})
                if last_ms > row_ref["last_at"]:
                    row_ref["last_at"] = last_ms
    except Exception as e:
        print(f"traffic MK access_list error: {e}")
    for rec in _traffic_records(("mk",), svc):
        rec_rng = _clean_rid(rec.get("range", ""))
        if not _is_mk_range(rec_rng):
            rec_rng = "RC-" + rec["number"][:8]
        add("mk", rec_rng, 1, rec["time"])
    for r_key in bot_settings.get("api_ranges", {}):
        cr = _clean_rid(r_key)
        if _is_mk_range(cr):
            rows.setdefault(("mk", cr), {"range": cr, "provider": "mk", "hits": 0, "last_at": 0})
    for srv_name, cnt_map in bot_settings.get("stex_services", {}).items():
        if not _is_facebook_hit(srv_name):
            continue
        if isinstance(cnt_map, dict):
            for rng_list in cnt_map.values():
                for r_key in (rng_list or []):
                    cr = _clean_rid(r_key)
                    if _is_mk_range(cr):
                        rows.setdefault(("mk", cr), {"range": cr, "provider": "mk", "hits": 0, "last_at": 0})
    try:
        mk_cutoff_s = time.time() - TRAFFIC_WINDOW_MIN * 60
        with _mk_lock:
            mk_entries = list(mk_requests.values())
        for me in mk_entries:
            if float(me.get("time", 0) or 0) < mk_cutoff_s:
                continue
            cr = _clean_rid(me.get("rid") or ("RC-" + re.sub(r"\D", "", str(me.get("range") or ""))))
            if _is_mk_range(cr) and len(cr) > 3:
                rows.setdefault(("mk", cr), {"range": cr, "provider": "mk", "hits": 0, "last_at": int(float(me.get("time", 0) or 0) * 1000)})
    except Exception:
        pass
    out = []
    for r in rows.values():
        r["rate"] = _sl_range_price(r["range"]) if r["provider"] == "sl" else _api_rate_for(r["range"])
        r["high_traffic"] = r["hits"] >= HIGH_TRAFFIC_MIN
        out.append(r)
    out.sort(key=lambda x: (-x["hits"], -x["last_at"]))
    return out

# debounced saver: API traffic never writes the whole DB on every request
_api_dirty = threading.Event()
def api_mark_dirty():
    _api_dirty.set()

def api_flush_thread():
    while True:
        _api_dirty.wait()
        time.sleep(2)
        _api_dirty.clear()
        save_db()

# ==========================================
# 🌐 AUTO BASE URL  (no manual setup needed on any host)
# Priority:
#   1) Admin panel "API URL" (manual override, optional)
#   2) PUBLIC_BASE_URL env var (optional)
#   3) Hosting-platform env vars (Render, Railway, Koyeb, Fly, Heroku, HF Spaces, Replit, Codespaces, Azure)
#   4) Auto-detected from the first real HTTP request that reaches this server
#      (Render/UptimeRobot health checks, browser visit, API call ...) - saved to disk
#   5) Server public IP + PORT  (VPS / no domain)
# So the Base URL shown in the bot is always a real, working address.
# ==========================================
# Fallback shown in the bot when nothing else is known yet (set env DEFAULT_PUBLIC_BASE to change).
DEFAULT_PUBLIC_BASE = os.environ.get("DEFAULT_PUBLIC_BASE", "https://sidbuyermukter-rc-iasin.4h4.zero-bot.org").strip().rstrip("/")
_detected_base = ""
_public_ip_cache = {"value": "", "ts": 0.0}

def _with_scheme(value):
    value = (value or "").strip().rstrip("/")
    if not value:
        return ""
    if not re.match(r"^https?://", value, re.I):
        value = "https://" + value
    return value

def _platform_base_from_env():
    e = os.environ.get
    if e("RENDER_EXTERNAL_URL"):
        return _with_scheme(e("RENDER_EXTERNAL_URL"))
    if e("RAILWAY_PUBLIC_DOMAIN"):
        return _with_scheme(e("RAILWAY_PUBLIC_DOMAIN"))
    if e("RAILWAY_STATIC_URL"):
        return _with_scheme(e("RAILWAY_STATIC_URL"))
    if e("KOYEB_PUBLIC_DOMAIN"):
        return _with_scheme(e("KOYEB_PUBLIC_DOMAIN"))
    if e("FLY_APP_NAME"):
        return f"https://{e('FLY_APP_NAME')}.fly.dev"
    if e("HEROKU_APP_NAME"):
        return f"https://{e('HEROKU_APP_NAME')}.herokuapp.com"
    if e("SPACE_HOST"):
        return _with_scheme(e("SPACE_HOST"))
    if e("REPLIT_DEV_DOMAIN"):
        return _with_scheme(e("REPLIT_DEV_DOMAIN"))
    if e("CODESPACE_NAME") and e("GITHUB_CODESPACES_PORT_FORWARDING_DOMAIN"):
        port = e("PORT", "10000")
        return f"https://{e('CODESPACE_NAME')}-{port}.{e('GITHUB_CODESPACES_PORT_FORWARDING_DOMAIN')}"
    if e("WEBSITE_HOSTNAME"):
        return _with_scheme(e("WEBSITE_HOSTNAME"))
    return ""

def _is_private_host(host):
    hostname = re.sub(r":\d+$", "", (host or "").strip().lower()).strip("[]")
    if not hostname or hostname in ("localhost", "0.0.0.0", "::1", "::"):
        return True
    if hostname.endswith((".local", ".internal", ".localhost", ".svc", ".cluster.local")):
        return True
    try:
        ip = ipaddress.ip_address(hostname)
        return ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_unspecified
    except ValueError:
        return "." not in hostname   # bare internal service names like "web"

def _remember_base(base):
    global _detected_base
    if not base or base == _detected_base:
        return
    _detected_base = base
    bot_settings["detected_base"] = base
    save_db()

@health_check_web.before_request
def _auto_detect_public_base():
    # Learn the real public address from any incoming request (main bot only).
    if IS_CHILD:
        return None
    try:
        host = ((request.headers.get("X-Forwarded-Host") or "").split(",")[0].strip()
                or (request.headers.get("Host") or "").strip())
        if not host or _is_private_host(host):
            return None
        proto = (request.headers.get("X-Forwarded-Proto") or "").split(",")[0].strip().lower()
        if proto not in ("http", "https"):
            proto = "https" if '"https"' in (request.headers.get("CF-Visitor") or "") else ""
        if not proto:
            raw_ip = re.sub(r":\d+$", "", host)
            is_ip = bool(re.fullmatch(r"[\d.]+|\[[0-9a-fA-F:]+\]", raw_ip))
            proto = "http" if (is_ip or re.search(r":\d+$", host)) else "https"
        _remember_base(f"{proto}://{host}")
    except Exception:
        pass
    return None

def _server_ip_base():
    now = time.time()
    if not _public_ip_cache["value"] or now - _public_ip_cache["ts"] > 3600:
        ip = ""
        for url in ("https://api.ipify.org", "https://ifconfig.me/ip", "https://icanhazip.com"):
            try:
                ip = requests.get(url, timeout=3).text.strip()
                if re.fullmatch(r"[\d.]+", ip):
                    break
                ip = ""
            except Exception:
                ip = ""
        _public_ip_cache.update(value=ip, ts=now)
    ip = _public_ip_cache["value"]
    port = os.environ.get("PORT") or os.environ.get("SERVER_PORT") or "10000"
    sip = (os.environ.get("SERVER_IP") or "").strip()
    if sip and not _is_private_host(sip):
        ip = sip
    return f"http://{ip}:{port}" if ip else f"http://localhost:{port}"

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
    cached = str(bot_settings.get("detected_base") or "").strip().rstrip("/")
    if cached:
        return cached
    if DEFAULT_PUBLIC_BASE:
        return DEFAULT_PUBLIC_BASE
    return _server_ip_base()

@health_check_web.route(API_PATH, methods=["GET", "OPTIONS"])
@health_check_web.route(API_PATH + "/", methods=["GET", "OPTIONS"])
def api_root():
    # Open the Base URL in a browser -> shows that the API is alive.
    if request.method == "OPTIONS":
        return _env(200, "ok")
    base = get_public_base()
    return _env(200, "ok", {
        "service": "TGZ NUMBER & OTP API",
        "base_url": f"{base}{API_PATH}",
        "auth_header": "mauthapi: <your_api_key>",
        "endpoints": ["POST /getnum", "GET /otp", "GET /success-otp", "GET /liveaccess",
                      "GET /console", "GET /radar", "GET /balance", "GET /ranges", "GET /hot-ranges"],
    }, "API is working")

def api_base_full():
    return get_public_base() + API_PATH

def set_user_api_enabled(uid, flag):
    flag = bool(flag)
    u = get_user(uid)
    u["api_enabled"] = flag
    user_cache[_uid_key(uid)] = u
    try:
        db.collection('users').document(str(uid)).set({"api_enabled": flag}, merge=True)
    except Exception as e:
        print(f"api_enabled save error {uid}: {e}")
    if flag:
        ensure_user_api_key(uid)
    try:
        send_message(uid, render_body_text("✅ <b>API ENABLED</b>\nAPI DOCUMENT বাটনে গিয়ে আপনার API Key দেখুন।" if flag
                                           else "🚫 <b>API DISABLED</b>\nআপনার API বন্ধ করা হয়েছে।"))
    except Exception:
        pass

API_USERS_PER_PAGE = 8

def api_users_view(page=0, only_uid=None):
    rows = []
    try:
        for snap in db.collection('users').stream():
            if snap.id not in agent_owner_ids():
                rows.append((snap.id, snap.to_dict()))
    except Exception:
        pass
    total = len(rows)
    enabled = sum(1 for _, d in rows if d.get("api_enabled"))
    if only_uid is not None:
        rows = [r for r in rows if r[0] == str(only_uid)]
        page, pages = 0, 1
    else:
        rows.sort(key=lambda r: int(r[0]) if str(r[0]).isdigit() else 0)
        pages = max(1, (len(rows) + API_USERS_PER_PAGE - 1) // API_USERS_PER_PAGE)
        page = max(0, min(page, pages - 1))
        rows = rows[page * API_USERS_PER_PAGE:(page + 1) * API_USERS_PER_PAGE]
    txt = (f"🔌 <b>API USERS</b>\n━━━━━━━━━━━━━━━\n"
           f"👥 Users: <b>{total}</b> │ ✅ API ON: <b>{enabled}</b>\n"
           f"📄 Page {page + 1}/{pages}\n"
           f"<i>Toggle দিয়ে ইউজারের API চালু/বন্ধ করুন। বন্ধ থাকলে API কাজ করবে না এবং Key দেখা যাবে না।</i>")
    if only_uid is not None and not rows:
        txt += "\n\n❌ User not found in database."
    kb = []
    pg = "f" if only_uid is not None else str(page)
    for uid, d in rows:
        name = (d.get("display_name") or "User")[:10]
        on = bool(d.get("api_enabled"))
        kb.append([{"text": f"{name} · {uid}", "callback_data": "ignore", "style": "primary"},
                   {"text": "API ON ✅" if on else "API OFF 🚫", "callback_data": f"ul_t_{uid}_{pg}",
                    "style": "success" if on else "danger"}])
    if only_uid is None:
        nav = []
        if page > 0:
            nav.append({"text": "◀ Prev", "callback_data": f"ul_p_{page - 1}", "style": "primary"})
        if page < pages - 1:
            nav.append({"text": "Next ▶", "callback_data": f"ul_p_{page + 1}", "style": "primary"})
        if nav:
            kb.append(nav)
    kb.append([{"text": "Find User ID", "callback_data": "ul_find", "style": "success"}])
    kb.append([{"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "back_to_admin", "style": "danger"}])
    return render_body_text(txt), {"inline_keyboard": kb}

API_KEY_PREFIX = "RCHUBKEY"
API_KEY_SUFFIX_LEN = 7          # RCHUBKEY + 7 digits = 15 characters total

def _new_api_key():
    return API_KEY_PREFIX + "".join(secrets.choice("0123456789") for _ in range(API_KEY_SUFFIX_LEN))

def ensure_user_api_key(uid, regenerate=False):
    with _api_lock:
        user = get_user(uid)
        old = user.get("api_key")
        if old and not regenerate:
            api_key_index[old] = uid
            return old
        if old:
            api_key_index.pop(old, None)
        # Format: RCHUBKEY + 7 digits = 15 characters total (e.g. RCHUBKEY5125214)
        while True:
            key = _new_api_key()
            if key not in api_key_index:
                break
        user["api_key"] = key
        user_cache[_uid_key(uid)] = user
        try:
            db.collection('users').document(str(uid)).set({"api_key": key}, merge=True)
        except Exception as e:
            print(f"API key save error for {uid}: {e}")
        api_key_index[key] = uid
        return key

def load_api_keys():
    with _api_lock:
        api_key_index.clear()
        try:
            for snap in db.collection('users').stream():
                d = snap.to_dict()
                if d.get("api_key"):
                    api_key_index[d["api_key"]] = int(snap.id)
        except Exception as e:
            print(f"API key index load error: {e}")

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

@health_check_web.after_request
def _api_cors(resp):
    if request.path.startswith(API_PATH + "/"):
        resp.headers["Access-Control-Allow-Origin"] = "*"
        resp.headers["Access-Control-Allow-Headers"] = "mauthapi, X-API-Key, Content-Type"
        resp.headers["Access-Control-Allow-Methods"] = "GET, POST, OPTIONS"
    return resp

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

def _compact_rid(rid):
    return re.sub(r"\s+", "", str(rid or "")).replace("+", "")

def _is_mk_range(rid):
    """RC-<digits> (example RC-23276345)  ->  the number comes from MK Network."""
    return bool(re.match(r"(?i)^rc-", _compact_rid(rid)))

def _mk_range_of(rid):
    """RC-23276345 -> 23276345 (the range that MK Network understands)."""
    return re.sub(r"(?i)^rc-", "", _compact_rid(rid))

def _is_sl_range(rid):
    """Named SL range such as SLVN-ITA-1 (letters + dash). Digit ranges stay Stex ranges. RC- is MK, never SL."""
    s_ = _compact_rid(rid)
    if _is_mk_range(s_):
        return False
    return bool(re.match(r"(?i)^[a-z]+-", s_))

def _clean_rid(rid):
    s_ = _compact_rid(rid)
    if not s_:
        return ""
    if _is_mk_range(s_):          # RC-<digits>: keep the RC- marker, drop trailing X's
        return "RC-" + re.sub(r"(?i)x+$", "", _mk_range_of(s_))
    if _is_sl_range(s_):          # named SL range: only a trailing 'XXX' marker is dropped (SLVN-MEX stays)
        return re.sub(r"(?i)xxx$", "", s_)
    return re.sub(r"(?i)x+$", "", s_)

def _sl_range_price(rid):
    # Explicit SL range price always wins for SL allocations, even when the
    # global reward switch is enabled.
    for r, p in bot_settings.get("sl_ranges", {}).items():
        if str(r).strip().upper() == str(rid).strip().upper():
            return float(p)
    return float(bot_settings.get("otp_reward", 0.0))

def sl_ranges_text():
    rs = bot_settings.get("sl_ranges", {})
    return (f"🌐 <b>SL RANGES</b>\n━━━━━━━━━━━━━━━\nTotal: <b>{len(rs)}</b>\n"
            "<i>API তে এই নামের range (যেমন SLVN-ITA-1) চাইলে SL provider থেকে নাম্বার আসবে। এখানে price set করা যাবে।</i>")

def sl_ranges_keyboard():
    kb = []
    for rng, price in bot_settings.get("sl_ranges", {}).items():
        kb.append([{"text": f"{rng} — {price} TK", "icon_custom_emoji_id": "5337132498965010628", "callback_data": "ignore", "style": "primary"},
                   {"text": "Delete", "icon_custom_emoji_id": "5420130255174145507", "callback_data": f"slr_del_{rng}", "style": "danger"}])
    kb.append([{"text": "Add SL Range", "icon_custom_emoji_id": "5420323438508155202", "callback_data": "slr_add", "style": "success"}])
    kb.append([{"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "sl_control", "style": "danger"}])
    return {"inline_keyboard": kb}

def sl_rng_cancel_kb():
    return {"inline_keyboard": [[{"text": "Cancel", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "slr_main", "style": "danger"}]]}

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

def is_public_url(url):
    try:
        p = urlparse(url)
        if p.scheme not in ("http", "https") or not p.hostname:
            return False
        for info in socket.getaddrinfo(p.hostname, p.port or (443 if p.scheme == "https" else 80)):
            if not ipaddress.ip_address(info[4][0]).is_global:
                return False
        return True
    except Exception:
        return False

def _post_webhook(url, payload):
    try:
        if not is_public_url(url):
            return
        requests.post(url, json=payload, timeout=5, allow_redirects=False)
    except Exception as e:
        print(f"API webhook error: {e}")

def _notify_number(uid, num, rng, rate):
    """Show the API-taken number in the user's bot inbox."""
    try:
        display = "+" + num
        txt = render_body_text(
            f"{get_flag_info_html(display)} <b>API NUMBER</b>\n"
            f"━━━━━━━━━━━━━━━\n"
            f"📍 Range: <code>{html.escape(str(rng))}</code>\n"
            f"💰 Rate: <b>{rate} TK/OTP</b>\n"
            f"⌛ OTP আসলে এখানেই পাবেন।")
        kb = [[{"text": display, "icon_custom_emoji_id": "5337132498965010628",
                "copy_text": {"text": display}, "style": "success"}]]
        send_message(uid, txt, reply_markup={"inline_keyboard": kb})
    except Exception as e:
        print(f"API number notify error: {e}")

def api_on_otp(num, owner_id, otp, msg_text, app_name, provider="", rng=""):
    """Called by the SMS listener the moment an OTP arrives for an owned number.
    The OTP goes to EVERY place the number is linked to:
      - API  : /otp (long-poll), /success-otp and the callback_url (webhook)
      - Bot  : the user's inbox (sent by the caller)
    A number taken inside the bot (not through the API) is also written to the owner's API log,
    so an API-enabled user can read it from /success-otp or /otp?number=... too."""
    with _api_lock:
        found = _find_api_number(num)
        if found and _uid_key(found[1].get("uid")) != _uid_key(owner_id):
            return
        if found:
            n, meta = found
        else:
            if not get_user(owner_id).get("api_enabled", False):
                return
            n, meta = _digits(num), {"range": "", "callback": ""}
        hit_rng = _clean_rid(meta.get("range") or rng or "")
        if not hit_rng:
            hit_rng = _fw_range_from_number(n)
        if provider == "mk" and not _is_mk_range(hit_rng):
            d_rng = re.sub(r"\D", "", hit_rng)
            hit_rng = f"RC-{d_rng}" if d_rng else f"RC-{n[:8]}"
        ts = int(time.time() * 1000)
        entry = {"otp_id": f"{n}{ts}", "number": n, "otp": str(otp), "message": str(msg_text),
                 "service": app_name, "range": hit_rng, "provider": provider or "", "time": ts}
        log = api_otp_log.setdefault(str(owner_id), [])
        log.insert(0, entry)
        del log[50:]
        api_hits.appendleft({"range": hit_rng, "sid": str(app_name).title(),
                             "message": re.sub(r"\d{4,}", lambda m: "*" * len(m.group(0)), str(msg_text)),
                             "time": ts, "provider": provider or ""})
        cb = meta.get("callback")
    with _otp_cv:
        _otp_cv.notify_all()          # wakes every waiting /otp?wait= request instantly
    api_mark_dirty()
    if cb:
        payload = {"event": "otp", **{k: entry[k] for k in ("otp_id", "number", "otp", "message", "service", "range", "provider", "time")}}
        threading.Thread(target=_post_webhook, args=(cb, payload), daemon=True).start()

def api_cleanup_thread():
    while True:
        time.sleep(60)
        try:
            now = time.time()
            with _api_lock:
                for n in [n for n, m in api_numbers.items() if now - m.get("time", 0) > API_NUMBER_TTL]:
                    api_numbers.pop(n, None)
                    stex_assigned_numbers.pop(n, None)
            api_mark_dirty()
        except Exception as e:
            print(f"API cleanup error: {e}")

def _api_rate_for(rid):
    """Rate per OTP. No manual range stock needed: any range the provider can give works."""
    if IS_CHILD or global_rate_on():
        return float(bot_settings.get("otp_reward", 0.0))
    keys = [_clean_rid(rid)]
    if _is_mk_range(rid):
        mk_bare = _mk_range_of(rid)
        if mk_bare and mk_bare not in keys:
            keys.append(mk_bare)
    for cand in keys:
        for r, p in bot_settings.get("api_ranges", {}).items():          # optional manual override
            if _clean_rid(r) == cand:
                return float(p)
        for srv, cnts in bot_settings.get("stex_services", {}).items():   # same rate as the bot service
            for cnt, ranges in cnts.items():
                if any(_clean_rid(x) == cand for x in ranges):
                    rate = bot_settings.get("stex_service_rates", {}).get(srv, {}).get(cnt)
                    if rate is not None:
                        return float(rate)
    return float(bot_settings.get("otp_reward", 0.0))

def _api_range_allowed(rid):
    """True if rid equals / extends a range the admin configured (services or API ranges)."""
    ranges = set()
    for cnts in bot_settings.get("stex_services", {}).values():
        for rl in cnts.values():
            for x in rl:
                ranges.add(_clean_rid(x))
    for x in bot_settings.get("api_ranges", {}):
        ranges.add(_clean_rid(x))
    ranges.discard("")
    return any(rid == r or rid.startswith(r) for r in ranges)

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
        if n_obj["shares"] >= cfg_for(uid, "num_share") or 1:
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
    raw_rid_input = body.get("rid") or body.get("range") or request.args.get("rid") or request.args.get("range") or request.form.get("rid")
    rid = _clean_rid(raw_rid_input)
    callback = str(body.get("callback_url") or request.args.get("callback_url") or "").strip()
    if not rid or not re.fullmatch(r"[A-Za-z0-9_\-:.]{1,64}", rid):
        return _env(400, "bad_request", None, "'rid' (range digits, no XXX) is required")
    if callback and not is_public_url(callback):
        return _env(400, "bad_request", None, "callback_url must be a public http(s) URL")
    # Number sources for the API (in order):
    #   1) uploaded stock (incl. Nexor files) whose number starts with rid
    #   2) RC- range -> MK Network | SL range (SLVN-xxx-n) -> SL API | digit range -> StexSMS API
    if _is_mk_range(rid):
        # RC-<digits> -> MK Network only
        if not re.sub(r"\D", "", _mk_range_of(rid)):
            return _env(400, "bad_request", None, "'rid' needs the range digits after RC-")
        num, d = fetch_for(uid, raw_rid_input)
        if not num:
            reason = ""
            if time.time() - MK_LAST_ERROR.get("time", 0) < 15 and MK_LAST_ERROR.get("msg"):
                reason = " | MK: " + MK_LAST_ERROR.get("msg", "")[:120]
            return _out_of_stock("out of stock" + reason)
        price = _api_rate_for(rid)
        is_nexor = False
    elif _is_sl_range(rid):
        # SL range (SLVN-xxx-n) -> SL API only
        num, d = fetch_for(uid, rid)
        if not num:
            reason = ""
            if time.time() - SL_LAST_ERROR.get("time", 0) < 15:
                reason = " | SL: " + SL_LAST_ERROR.get("msg", "")[:120]
            return _out_of_stock("out of stock" + reason)
        price = _sl_range_price(rid)
        is_nexor = False
    else:
        # digit range -> uploaded stock first; StexSMS if available
        num, d, price, is_nexor = _api_take_local(rid, uid)
        if not num:
            if _is_stex_console_only():
                return _out_of_stock("out of stock | Stex is in console-only mode; toggle Stex mode in admin settings or use RC-<range> for MK")
            num, d = fetch_for(uid, rid)
            if not num:
                reason = ""
                if time.time() - STEX_LAST_ERROR.get("time", 0) < 15 and STEX_LAST_ERROR.get("msg"):
                    reason = " | Stex: " + STEX_LAST_ERROR.get("msg", "")[:120]
                return _out_of_stock("out of stock" + reason)
            price = _api_rate_for(rid)
            is_nexor = False
    _ap = agent_mark_number(uid, num, rid)
    if _ap is not None:
        price = _ap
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
            owns = bool(found and _uid_key(found[1].get("uid")) == _uid_key(uid))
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
            _otp_cv.wait(timeout=min(rem, 0.2))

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

def _api_user_agent_meta(uid):
    a = _agent_of_user(uid)
    if not a:
        ok = agent_owner_key(uid)
        if ok:
            a = _agents().get(ok)
    if not a:
        return "", ""
    agent_name = str(a.get("name") or "").strip()
    news_ch = _normalize_tg_channel_url((a.get("cfg") or {}).get("news_channel", ""))
    return agent_name, news_ch

@health_check_web.route(API_PATH + "/profile", methods=["GET", "OPTIONS"])
def api_profile():
    if request.method == "OPTIONS":
        return _env(200, "ok")
    uid, err = _api_auth()
    if err: return err
    u = get_user(uid)
    agent_name, news_ch = _api_user_agent_meta(uid)
    return _env(200, "ok", {
        "user_id": uid,
        "balance": round(float(u.get("balance", 0.0)), 4),
        "total_otps": u.get("total_otps", 0),
        "currency": "TK",
        "agent_name": agent_name,
        "news_channel": news_ch
    }, "ok")

@health_check_web.route(API_PATH + "/balance", methods=["GET", "OPTIONS"])
def api_balance():
    if request.method == "OPTIONS":
        return _env(200, "ok")
    uid, err = _api_auth()
    if err: return err
    u = get_user(uid)
    agent_name, news_ch = _api_user_agent_meta(uid)
    return _env(200, "ok", {
        "user_id": uid,
        "balance": round(float(u.get("balance", 0.0)), 4),
        "total_otps": u.get("total_otps", 0),
        "currency": "TK",
        "agent_name": agent_name,
        "news_channel": news_ch
    }, "ok")

@health_check_web.route(API_PATH + "/ranges", methods=["GET", "OPTIONS"])
def api_ranges_list():
    if request.method == "OPTIONS":
        return _env(200, "ok")
    uid, err = _api_auth()
    if err: return err
    svc = (request.args.get("service") or "facebook").strip() or "facebook"
    rows = traffic_snapshot(svc)
    return _env(200, "ok", {"service": "Facebook", "window_min": TRAFFIC_WINDOW_MIN,
                            "ranges": [{"range": r["range"], "provider": r["provider"], "rate": r["rate"],
                                        "hits": r["hits"], "high_traffic": r["high_traffic"]} for r in rows]}, "ok")

@health_check_web.route(API_PATH + "/hot-ranges", methods=["GET", "OPTIONS"])
def api_hot_ranges():
    """High-traffic ranges of a service (Facebook-only) from ALL providers (Stex, SL, MK), plus which provider is busier."""
    if request.method == "OPTIONS":
        return _env(200, "ok")
    uid, err = _api_auth()
    if err: return err
    svc = (request.args.get("service") or "facebook").strip() or "facebook"
    try:
        limit = max(1, min(int(request.args.get("limit", 20) or 20), 100))
    except ValueError:
        limit = 20
    rows = traffic_snapshot(svc)
    all_provs = ("stex", "sl", "mk")
    prov = {}
    for p in all_provs:
        pr = [r for r in rows if r["provider"] == p]
        prov[p] = {"total_hits": sum(r["hits"] for r in pr),
                   "high_traffic_ranges": sum(1 for r in pr if r["high_traffic"]),
                   "high_traffic": any(r["high_traffic"] for r in pr)}
    top = max(prov, key=lambda p: prov[p]["total_hits"]) if any(v["total_hits"] for v in prov.values()) else ""
    # keep ALL active providers (Stex, SL, MK) visible: guarantee fair quota per provider, then fill by hits
    picked, seen = [], set()
    active_provs = [p for p in all_provs if any(r["provider"] == p for r in rows)]
    if active_provs:
        quota = max(2, limit // len(active_provs))
        for p in active_provs:
            for r in [x for x in rows if x["provider"] == p][:quota]:
                picked.append(r); seen.add((r["provider"], r["range"]))
    for r in rows:
        if len(picked) >= limit:
            break
        if (r["provider"], r["range"]) not in seen:
            picked.append(r); seen.add((r["provider"], r["range"]))
    picked.sort(key=lambda x: (-x["hits"], -x["last_at"]))
    return _env(200, "ok", {"service": "Facebook", "window_min": TRAFFIC_WINDOW_MIN,
                            "high_traffic_min_hits": HIGH_TRAFFIC_MIN, "top_provider": top, "providers": prov,
                            "ranges": [{"range": r["range"], "provider": r["provider"], "rate": r["rate"],
                                        "hits": r["hits"], "high_traffic": r["high_traffic"],
                                        "last_at": r["last_at"]} for r in picked[:limit]]}, "ok")

def _format_console_range(raw_rng):
    r = str(raw_rng or "").strip()
    if not r:
        return ""
    if _is_sl_range(r):
        return _clean_rid(r)
    if _is_mk_range(r):
        cr = _clean_rid(r)
        return cr + "XXX" if cr and not cr.upper().endswith("X") else cr
    cr = _clean_rid(r)
    return cr + "XXX" if cr and not cr.upper().endswith("X") else r

@health_check_web.route(API_PATH + "/liveaccess", methods=["GET", "OPTIONS"])
def api_liveaccess():
    if request.method == "OPTIONS":
        return _env(200, "ok")
    uid, err = _api_auth()
    if err: return err
    mk_rows = [r for r in traffic_snapshot("facebook") if r["provider"] == "mk"]
    mk_ranges = [r["range"] for r in mk_rows if r.get("range")]
    data, cached = _provider_get("liveaccess", 60)
    if data is not None and "services" in data:
        services = [dict(sv, provider="stex") for sv in data.get("services", [])
                    if _is_facebook_hit(sv.get("sid", ""))]
        try:
            sl_by = {}
            for rec in _traffic_records(("sl",), "FACEBOOK"):
                if rec["service"] and _is_facebook_hit(rec["service"]):
                    d_ = sl_by.setdefault(rec["service"], {"sid": "Facebook", "provider": "sl", "last_at": 0, "ranges": []})
                    d_["last_at"] = max(d_["last_at"], rec["time"])
                    for n in bot_settings.get("sl_ranges", {}):
                        if (rec["range"] and rec["range"] == n) or (not rec["range"] and _sl_iso_from_name(n) == rec["iso"]):
                            if n not in d_["ranges"]:
                                d_["ranges"].append(n)
            services += list(sl_by.values())
        except Exception as e:
            print(f"liveaccess SL merge error: {e}")
        if mk_ranges:
            services.append({
                "sid": "Facebook",
                "provider": "mk",
                "last_at": max((r.get("last_at", 0) for r in mk_rows), default=0),
                "ranges": mk_ranges,
            })
        return _env(200, "ok", {"cached": cached, "services": services}, "ok")
    seen = {}
    for h in list(api_hits):
        if not _is_facebook_hit(h.get("sid", ""), h.get("message", "")):
            continue
        sid_label = (str(h.get("sid") or "").strip() or "Facebook")
        seen.setdefault(sid_label, {"sid": sid_label, "last_at": h["time"], "ranges": []})
        fr = _format_console_range(h.get("range", ""))
        if fr and fr not in seen[sid_label]["ranges"]:
            seen[sid_label]["ranges"].append(fr)
    if mk_ranges:
        sv = seen.setdefault("Facebook", {"sid": "Facebook", "last_at": 0, "ranges": []})
        sv["last_at"] = max(sv["last_at"], max((r.get("last_at", 0) for r in mk_rows), default=0))
        for mr in mk_ranges:
            if mr not in sv["ranges"]:
                sv["ranges"].append(mr)
    return _env(200, "ok", {"cached": False, "services": list(seen.values())}, "ok")

def _build_merged_console_hits(cutoff_ms=None):
    mask = lambda t: re.sub(r"\d{4,}", lambda m: "*" * len(m.group(0)), str(t))
    cutoff = cutoff_ms if cutoff_ms is not None else (int(time.time() * 1000) - 15 * 60 * 1000)
    merged = []
    seen_keys = set()

    data, cached = _provider_get("console", 1)
    if data is not None and "hits" in data:
        for h in data.get("hits", []):
            if not _is_facebook_hit(h.get("sid", ""), h.get("message", "")):
                continue
            rng = str(h.get("range", "")).strip()
            msg = mask(h.get("message", ""))
            ts = int(h.get("time", 0) or 0)
            k = (rng, ts // 1000, msg[:40])
            if k not in seen_keys:
                seen_keys.add(k)
                merged.append({
                    "range": rng,
                    "sid": (str(h.get("sid") or "").strip() or "Facebook"),
                    "message": msg,
                    "time": ts,
                    "provider": "stex",
                })

    try:
        mk_items, _ = _mk_radar(limit=100, ttl=3)
        for it in mk_items:
            row = _mk_radar_row(it)
            if not row:
                continue
            ts = int(row.get("time", 0) or 0)
            if ts < cutoff or not _is_facebook_hit(row.get("sid", ""), row.get("message", "")):
                continue
            rng = row.get("range_display") or _format_console_range(row.get("range", ""))
            if not rng:
                continue
            msg = mask(row.get("message", ""))
            k = (rng, ts // 1000, msg[:40])
            if k not in seen_keys:
                seen_keys.add(k)
                merged.append({
                    "range": rng,
                    "sid": (str(row.get("sid") or "").strip() or "Facebook"),
                    "message": msg,
                    "time": ts,
                    "provider": "mk",
                })
    except Exception as e:
        print(f"api_console MK radar error: {e}")

    with _api_lock:
        local_hits = list(api_hits)
    for h in local_hits:
        ts = int(h.get("time", 0) or 0)
        if ts < cutoff or not _is_facebook_hit(h.get("sid", ""), h.get("message", "")):
            continue
        rng = _format_console_range(h.get("range", ""))
        if not rng:
            continue
        msg = mask(h.get("message", ""))
        k = (rng, ts // 1000, msg[:40])
        if k not in seen_keys:
            seen_keys.add(k)
            merged.append({
                "range": rng,
                "sid": (str(h.get("sid") or "").strip() or "Facebook"),
                "message": msg,
                "time": ts,
                "provider": "mk" if _is_mk_range(rng) else ("sl" if _is_sl_range(rng) else "stex"),
            })

    merged.sort(key=lambda x: -int(x.get("time", 0) or 0))
    return merged[:120], bool(data is not None and cached)

@health_check_web.route(API_PATH + "/console", methods=["GET", "OPTIONS"])
def api_console():
    if request.method == "OPTIONS":
        return _env(200, "ok")
    uid, err = _api_auth()
    if err: return err
    merged, is_cached = _build_merged_console_hits()
    return _env(200, "ok", {"cached": is_cached, "hits": merged}, "ok")

@health_check_web.route(API_PATH + "/radar", methods=["GET", "OPTIONS"])
def api_radar():
    if request.method == "OPTIONS":
        return _env(200, "ok")
    uid, err = _api_auth()
    if err: return err
    merged, is_cached = _build_merged_console_hits()
    rows = traffic_snapshot("facebook")
    return _env(200, "ok", {
        "cached": is_cached,
        "service": "Facebook",
        "window_min": TRAFFIC_WINDOW_MIN,
        "hits": merged,
        "ranges": [{
            "range": r["range"],
            "provider": r["provider"],
            "rate": r["rate"],
            "hits": r["hits"],
            "high_traffic": r["high_traffic"],
            "last_at": r["last_at"],
        } for r in rows[:100]],
    }, "ok")

def api_doc_message(uid):
    u = get_user(uid)
    if not u.get("api_enabled", False):
        txt = ("━━━━━━━━━━━━━━━\n《 🔑 <b>API DOCUMENT</b> 》\n━━━━━━━━━━━━━━━\n"
               "🚫 <b>API DISABLED</b>\n"
               "আপনার অ্যাকাউন্টে API বন্ধ আছে।\n"
               "চালু করতে অ্যাডমিনের সাথে যোগাযোগ করুন।\n━━━━━━━━━━━━━━━")
        kb = {"inline_keyboard": [[{"text": "Close", "icon_custom_emoji_id": "5420130255174145507", "callback_data": "close_msg", "style": "danger"}]]}
        return txt, kb
    key = ensure_user_api_key(uid)
    txt = (f"━━━━━━━━━━━━━━━\n《 🔑 <b>API DOCUMENT</b> 》\n━━━━━━━━━━━━━━━\n"
           f"✅ <b>API ENABLED</b>\n"
           f"🔑 <b>YOUR API KEY:</b>\n<code>{key}</code>\n━━━━━━━━━━━━━━━\n"
           f"🌐 <b>BASE URL:</b>\n<code>{html.escape(api_base_full())}</code>\n━━━━━━━━━━━━━━━\n"
           f"📌 Header: <code>mauthapi: YOUR_KEY</code>")
    kb = {"inline_keyboard": [
        [{"text": "Regenerate Key", "icon_custom_emoji_id": "5375338737028841420", "callback_data": "api_regen", "style": "danger"}],
        [{"text": "Close", "icon_custom_emoji_id": "5420130255174145507", "callback_data": "close_msg", "style": "danger"}]]}
    return txt, kb

# ---------- Admin: API Range (just for the API, no service/country rules) ----------
def api_ranges_text():
    rs = bot_settings.get("api_ranges", {})
    return f"🔌 <b>API RANGES</b>\n━━━━━━━━━━━━━━━\nTotal: <b>{len(rs)}</b>\n<i>এই range গুলোতেই API থেকে নাম্বার পাওয়া যাবে।</i>"

def api_ranges_keyboard():
    kb = []
    for rng, price in bot_settings.get("api_ranges", {}).items():
        kb.append([{"text": f"{rng} — {price} TK", "icon_custom_emoji_id": "5337132498965010628", "callback_data": "ignore", "style": "primary"},
                   {"text": "Delete", "icon_custom_emoji_id": "5420130255174145507", "callback_data": f"api_rng_del_{rng}", "style": "danger"}])
    kb.append([{"text": "Add Range", "icon_custom_emoji_id": "5420323438508155202", "callback_data": "api_rng_add", "style": "success"}])
    kb.append([{"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "back_to_admin", "style": "danger"}])
    return {"inline_keyboard": kb}

def api_rng_cancel_kb():
    return {"inline_keyboard": [[{"text": "Cancel", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "api_rng_main", "style": "danger"}]]}

# ==========================================
# 🤖 MULTI-BOT SYSTEM
# Every extra bot runs as its own process of this same script (BOT_ROLE=child)
# with its own data file (users, balances, groups, settings).  A child inherits
# services / countries / rates / API ranges / emojis from this main bot, uses
# the StexSMS key set for it here, and has no stock-upload / service / key menus.
# All API traffic uses ONE base URL: the main server routes a child user's key
# (tgz_c<botid>_...) to that bot's private local port.
# ==========================================
CHILD_DATA_DIR = os.environ.get("CHILD_DATA_DIR", "child_bots_data")
MAIN_DATA_FILE = os.environ.get("MAIN_DATA_FILE", "")
INHERITED_KEYS = ["stex_services", "stex_service_rates", "api_ranges", "sl_ranges", "premium_flags", "premium_apps", "api_base_url"]
child_procs = {}
_child_lock = threading.RLock()

# ----- child side -----
def apply_inherited_settings():
    try:
        with open(MAIN_DATA_FILE, "r", encoding="utf-8") as fp:
            cfg = json.load(fp).get("settings", {}).get("bot_config", {})
    except Exception:
        return
    if "child_bots" not in cfg:
        return
    entry = cfg["child_bots"].get(CHILD_BOT_ID)
    if entry is None:
        print("🗑 This bot was removed from the main bot. Shutting down.")
        os._exit(0)
    for k in INHERITED_KEYS:
        if k in cfg:
            bot_settings[k] = cfg[k]
    bot_settings["stex_keys"] = [entry["stex_key"]] if entry.get("stex_key") else []

def child_sync_thread():
    while True:
        time.sleep(20)
        try:
            apply_inherited_settings()
        except Exception as e:
            print(f"Child sync error: {e}")

# ----- main side: process management -----
def _port_is_free(port):
    import socket as _s
    with _s.socket(_s.AF_INET, _s.SOCK_STREAM) as sk:
        sk.setsockopt(_s.SOL_SOCKET, _s.SO_REUSEADDR, 1)
        try:
            sk.bind(("127.0.0.1", port))
            return True
        except OSError:
            return False

def _free_child_port():
    used = set()
    for b in bot_settings.get("child_bots", {}).values():
        try:
            used.add(int(b.get("port", 0)))
        except Exception:
            pass
    main_port = int(os.environ.get("PORT") or os.environ.get("SERVER_PORT") or 10000)
    p = 18100
    while p in used or p == main_port or not _port_is_free(p):
        p += 1
    return p

# one shared session that NEVER uses system HTTP(S)_PROXY for 127.0.0.1 calls
_child_http = requests.Session()
_child_http.trust_env = False
_child_http.mount("http://", HTTPAdapter(pool_connections=16, pool_maxsize=64))

def _child_alive(entry):
    try:
        r = _child_http.get(f"http://127.0.0.1:{entry['port']}/api/v1/", timeout=3)
        return r.status_code < 500
    except requests.RequestException:
        return False

def _ensure_child_up(bot_id, wait=25):
    """Make sure the child process runs AND its port answers; restart if not."""
    entry = bot_settings.get("child_bots", {}).get(bot_id)
    if not entry:
        return False
    p = child_procs.get(bot_id)
    if p is None or p.poll() is not None:
        try:
            start_child_bot(bot_id)
        except Exception as e:
            print(f"Child start error {bot_id}: {e}")
    end = time.time() + wait
    while time.time() < end:
        if _child_alive(entry):
            return True
        p = child_procs.get(bot_id)
        if p is not None and p.poll() is not None:
            # process died (maybe port clash) -> pick a new port and retry once
            if not _port_is_free(int(entry["port"])):
                entry["port"] = _free_child_port()
                _sync_fs()
            start_child_bot(bot_id)
        time.sleep(1)
    return False

def start_child_bot(bot_id):
    entry = bot_settings.get("child_bots", {}).get(bot_id)
    if not entry:
        return
    with _child_lock:
        old = child_procs.get(bot_id)
        if old and old.poll() is None:
            return
        os.makedirs(CHILD_DATA_DIR, exist_ok=True)
        env = os.environ.copy()
        env.pop("PORT", None)
        env.update({
            "BOT_ROLE": "child", "BOT_TOKEN": entry["token"], "CHILD_BOT_ID": bot_id,
            "CHILD_ADMIN_ID": str(entry["admin_id"]), "CHILD_PORT": str(entry["port"]),
            "BOT_DATA_FILE": os.path.abspath(os.path.join(CHILD_DATA_DIR, f"{bot_id}.json")),
            "MAIN_DATA_FILE": os.path.abspath(DATA_FILE),
        })
        base = get_public_base()
        if "YOUR-DOMAIN" not in base:
            env["PUBLIC_BASE_URL"] = base
        child_procs[bot_id] = subprocess.Popen([sys.executable, os.path.abspath(__file__)], env=env)
        print(f"🤖 Child bot started: {bot_id} (@{entry.get('username', '')})")

def stop_child_bot(bot_id):
    with _child_lock:
        p = child_procs.pop(bot_id, None)
    if p and p.poll() is None:
        p.terminate()
        try:
            p.wait(timeout=5)
        except Exception:
            p.kill()

def stop_all_children():
    for bid in list(child_procs):
        stop_child_bot(bid)

def child_monitor_thread():
    fails = {}
    while True:
        for bot_id in list(bot_settings.get("child_bots", {})):
            try:
                p = child_procs.get(bot_id)
                if p is None or p.poll() is not None:
                    start_child_bot(bot_id)
                    continue
                entry = bot_settings["child_bots"][bot_id]
                if _child_alive(entry):
                    fails[bot_id] = 0
                else:
                    fails[bot_id] = fails.get(bot_id, 0) + 1
                    if fails[bot_id] >= 4:       # ~1 min unresponsive -> restart
                        fails[bot_id] = 0
                        stop_child_bot(bot_id)
                        start_child_bot(bot_id)
            except Exception as e:
                print(f"Child monitor error {bot_id}: {e}")
        time.sleep(15)

# ----- main side: route a child user's API key to its bot -----
def _find_child_for_key(key):
    """Key format: tgz_c<botid>_<random>.  Match against every known bot id
    (no fragile split), so any number of bots works."""
    return None, None   # Add Bot system removed
    if not key.startswith("tgz_c"):
        return None, None
    rest = key[5:]
    for bid, entry in bot_settings.get("child_bots", {}).items():
        if rest.startswith(bid + "_"):
            return bid, entry
    return None, None

@health_check_web.before_request
def _child_api_proxy():
    if IS_CHILD or request.method == "OPTIONS" or not request.path.startswith(API_PATH + "/"):
        return None
    key = (request.headers.get("mauthapi") or request.headers.get("X-API-Key")
           or request.args.get("key") or request.args.get("api_key") or "").strip()
    if not key or key in api_key_index:
        return None
    bot_id, entry = _find_child_for_key(key)
    if not entry:
        return None
    url = f"http://127.0.0.1:{entry['port']}{request.path}"
    qs = request.query_string.decode()
    if qs:
        url += "?" + qs
    fwd = {h: request.headers[h] for h in ("Content-Type", "mauthapi", "X-API-Key") if h in request.headers}
    body = request.get_data()
    last_err = None
    for attempt in range(2):
        try:
            r = _child_http.request(request.method, url, headers=fwd, data=body, timeout=(5, 45))
            return Response(r.content, status=r.status_code,
                            content_type=r.headers.get("Content-Type", "application/json"))
        except requests.RequestException as e:
            last_err = e
            if attempt == 0:
                # child down / starting / wrong port -> bring it up, then retry once
                if not _ensure_child_up(bot_id):
                    break
                url = f"http://127.0.0.1:{bot_settings['child_bots'][bot_id]['port']}{request.path}"
                if qs:
                    url += "?" + qs
    print(f"Child proxy error {bot_id}: {last_err}")
    return _env(503, "unavailable", None, "bot service is starting, retry shortly", http=503)

# ----- ONE shared Base URL for several independent bots -----
# Set on the bot whose URL users use (env, comma separated; /api/v1 suffix optional):
#     PEER_API_URLS=https://bot2.example.com
# A request whose API key does NOT belong to this bot is forwarded to the peer bot(s);
# the peer that owns the key answers (its own balance, rates, SL/Stex keys, OTP inbox).
# Put it on every bot (each pointing at the other) and either URL works for both.
def _peer_urls():
    raw = os.environ.get("PEER_API_URLS", "") or ",".join(bot_settings.get("peer_api_urls", []) or [])
    out = []
    for u in re.split(r"[,\s]+", raw):
        u = _with_scheme(u)
        if u.endswith(API_PATH):
            u = u[:-len(API_PATH)].rstrip("/")
        if u and u not in out:
            out.append(u)
    return out

_peer_key_map = {}      # api_key -> peer base that owns it (speeds up later calls)

@health_check_web.before_request
def _peer_api_proxy():
    if request.method == "OPTIONS" or not request.path.startswith(API_PATH + "/"):
        return None
    if request.headers.get("X-TGZ-Peer"):          # already forwarded once -> never loop
        return None
    peers = _peer_urls()
    if not peers:
        return None
    key = (request.headers.get("mauthapi") or request.headers.get("X-API-Key")
           or request.args.get("key") or request.args.get("api_key") or "").strip()
    if not key or key in api_key_index:            # no key / my own key -> handle here
        return None
    first = _peer_key_map.get(key)
    order = ([first] if first in peers else []) + [p for p in peers if p != first]
    fwd = {h: request.headers[h] for h in ("Content-Type", "mauthapi", "X-API-Key") if h in request.headers}
    fwd["X-TGZ-Peer"] = "1"
    body = request.get_data()
    qs = request.query_string.decode()
    reached = False
    for base in order:
        url = base + request.path + ("?" + qs if qs else "")
        try:
            r = _child_http.request(request.method, url, headers=fwd, data=body, timeout=(5, 45))
        except requests.RequestException as e:
            print(f"Peer API error {base}: {e}")
            continue
        reached = True
        if r.status_code == 401:                   # key unknown there too -> try next peer
            continue
        _peer_key_map[key] = base
        return Response(r.content, status=r.status_code,
                        content_type=r.headers.get("Content-Type", "application/json"))
    if not reached:
        return _env(503, "unavailable", None, "peer bot not reachable, retry shortly", http=503)
    return None                                    # nobody knows the key -> normal local 401

# ----- main side: Admin Panel -> Add Bot UI -----
def bots_cancel_kb():
    return {"inline_keyboard": [[{"text": "Cancel", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "bots_main", "style": "danger"}]]}

def bots_main_text():
    n = len(bot_settings.get("child_bots", {}))
    return render_body_text(f"🤖 <b>BOT MANAGER</b>\n━━━━━━━━━━━━━━━\nTotal Bots: <b>{n}</b>\n<i>নতুন bot যোগ করুন অথবা আগেরগুলো manage করুন।</i>")

def bots_main_keyboard():
    kb = []
    for bid, b in bot_settings.get("child_bots", {}).items():
        p = child_procs.get(bid)
        run = "🟢" if p and p.poll() is None else "🔴"
        kb.append([{"text": f"{run} @{b.get('username', '?')}", "callback_data": f"bots_view_{bid}", "style": "primary"}])
    kb.append([{"text": "Add Bot", "icon_custom_emoji_id": "5420323438508155202", "callback_data": "bots_add", "style": "success"}])
    kb.append([{"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "back_to_admin", "style": "danger"}])
    return {"inline_keyboard": kb}

def handle_bots_callback(data, chat_id, msg_id):
    user_states.pop(chat_id, None)
    temp_data.pop(chat_id, None)
    bots = bot_settings.setdefault("child_bots", {})

    if data == "bots_main":
        edit_message(chat_id, msg_id, bots_main_text(), reply_markup=bots_main_keyboard())

    elif data == "bots_add":
        user_states[chat_id] = "wait_addbot_token"
        temp_data[chat_id] = {"msg_id": msg_id}
        edit_message(chat_id, msg_id, render_body_text("📝 নতুন বটের <b>Bot Token</b> দিন:"), reply_markup=bots_cancel_kb())

    elif data.startswith("bots_view_"):
        bid = data[len("bots_view_"):]
        b = bots.get(bid)
        if not b:
            return edit_message(chat_id, msg_id, bots_main_text(), reply_markup=bots_main_keyboard())
        p = child_procs.get(bid)
        status = "🟢 Running" if p and p.poll() is None else "🔴 Stopped"
        key = b.get("stex_key", "")
        txt = (f"🤖 <b>@{html.escape(b.get('username', ''))}</b>\n━━━━━━━━━━━━━━━\n"
               f"👤 Admin ID: <code>{b['admin_id']}</code>\n"
               f"🔑 StexSMS Key: <code>{html.escape(key[:8])}…</code>\n"
               f"📡 Status: {status}")
        kb = {"inline_keyboard": [
            [{"text": "Change API Key", "icon_custom_emoji_id": "5197288647275071607", "callback_data": f"bots_key_{bid}", "style": "primary"}],
            [{"text": "Remove Bot", "icon_custom_emoji_id": "5422557736330106570", "callback_data": f"bots_del_{bid}", "style": "danger"}],
            [{"text": "Back", "icon_custom_emoji_id": "5267490665117275176", "callback_data": "bots_main", "style": "primary"}]]}
        edit_message(chat_id, msg_id, render_body_text(txt), reply_markup=kb)

    elif data.startswith("bots_key_"):
        bid = data[len("bots_key_"):]
        if bid in bots:
            user_states[chat_id] = "wait_bot_newkey"
            temp_data[chat_id] = {"msg_id": msg_id, "bot_id": bid}
            edit_message(chat_id, msg_id, render_body_text("📝 নতুন <b>StexSMS API Key</b> দিন:"), reply_markup=bots_cancel_kb())

    elif data.startswith("bots_delok_"):
        bid = data[len("bots_delok_"):]
        if bid in bots:
            del bots[bid]
            save_db()
            stop_child_bot(bid)
        edit_message(chat_id, msg_id, bots_main_text(), reply_markup=bots_main_keyboard())

    elif data.startswith("bots_del_"):
        bid = data[len("bots_del_"):]
        kb = {"inline_keyboard": [[
            {"text": "Yes, Remove", "icon_custom_emoji_id": "5352694861990501856", "callback_data": f"bots_delok_{bid}", "style": "danger"},
            {"text": "No", "icon_custom_emoji_id": "5420130255174145507", "callback_data": f"bots_view_{bid}", "style": "primary"}]]}
        edit_message(chat_id, msg_id, render_body_text("⚠️ এই বটটি বন্ধ করে মুছে ফেলবেন?"), reply_markup=kb)

# ==========================================================================
# 🛡️ GROUP GUARD
#   Works ONLY in the groups that are added under  Admin Panel -> API Group.
#   * non-admin links / channel links / @channel mentions  -> deleted
#   * bad words (Bangla + English + Banglish, f*ck / ম***ি style) -> deleted
#   * /my  /search  /add  /rc  /rm  /mute  /unmute  /ban  /unban
#   * 10 PM (Bangladesh) auto "mute all", 6 AM auto "unmute all"
#   * reply-mute lasts 1 hour (Telegram lifts it by itself)
# ==========================================================================
import unicodedata
from datetime import timezone as _g_tz

GUARD_TZ_HOURS = 6              # Bangladesh = UTC+6
GUARD_NIGHT_START = 22          # 10 PM  -> auto mute all
GUARD_NIGHT_END = 6             # 6 AM   -> auto unmute all
GUARD_USER_MUTE_SEC = 3600      # reply-mute = 1 hour
GUARD_TRIGGER_COOLDOWN = 4      # seconds between two replies of the same saved name

_guard_admin_cache = {}         # (chat_id, user_id) -> (time, is_admin)
_guard_chat_cache = {}          # chat ref -> (time, chat dict or None)
_guard_trigger_last = {}        # (chat_id, name) -> time
_guard_warned_delete = set()

_G_NOPERM = {
    "can_send_messages": False, "can_send_audios": False, "can_send_documents": False,
    "can_send_photos": False, "can_send_videos": False, "can_send_video_notes": False,
    "can_send_voice_notes": False, "can_send_polls": False, "can_send_other_messages": False,
    "can_add_web_page_previews": False, "can_change_info": False, "can_invite_users": False,
    "can_pin_messages": False,
}
_G_GROUP_DEFAULT = {
    "can_send_messages": True, "can_send_audios": True, "can_send_documents": True,
    "can_send_photos": True, "can_send_videos": True, "can_send_video_notes": True,
    "can_send_voice_notes": True, "can_send_polls": True, "can_send_other_messages": True,
    "can_add_web_page_previews": True, "can_change_info": False, "can_invite_users": True,
    "can_pin_messages": False,
}

# --------------------------------------------------------------------------
# Bad-word lists  (edit freely).  Matching is token based, so normal words
# are not caught by accident.
# --------------------------------------------------------------------------
_G_N = lambda items: [unicodedata.normalize("NFC", x) for x in items]

# English: token starts with one of these
_G_EN_PREFIX = ["fuck", "fuk", "fck", "fvck", "phuck", "shit", "bitch", "bastard", "asshole",
                "cunt", "pussy", "whore", "slut", "dickhead", "nigga", "nigger", "faggot",
                "motherfuck", "bullshit"]
# English: token must be exactly this
_G_EN_EXACT = {"ass", "dick", "cock", "fag", "prick", "twat", "tits", "wanker"}

# Banglish (Bangla written in English letters)
_G_BL_PREFIX = ["madarchod", "madarchud", "maderchod", "madharchod", "bokachod", "bokachud",
                "bhosdi", "bhosda", "khanki", "khankir", "haramjad", "haramzad", "haramkhor",
                "harami", "kuttar", "kutar", "kuttir", "shuor", "suor", "shuar", "gandu",
                "chudi", "chudb", "chudm", "chudir", "chudbo", "chodna", "chodon", "chodis",
                "chodbo", "chodmar", "chudmar", "chutmar", "chutia", "chutiy",
                "cudi", "cudir", "cudbo", "cudmar", "codna", "codbo", "codis", "codon",
                "bhenchod", "behenchod", "bhosdike", "bhosdika", "gaandu", "gandmar",
                "chodachud", "chudachud", "bokachod", "haramir", "podmar", "randir", "randi"]
_G_BL_EXACT = {"bal", "baal", "baler", "baaler", "magi", "magir", "maagi", "maagir", "kutta",
               "kuta", "randi", "randir", "chod", "chud", "choda", "chuda", "chodi", "lauda",
               "sala", "shala", "salar", "shalar", "salara", "shalara", "salay", "shalay", "sali",
               "shali", "salir", "shalir", "saala", "shaala", "saalar", "shaalar",
               "lawda", "loda", "lodu", "lora", "chut", "chot", "gand", "gaand", "gaar",
               "bhoda", "voda", "vodai", "bhodai", "bessha", "beshya", "beshyar", "besshar",
               "nangi", "hijra", "pod", "podmar", "bokachoda", "bokacoda", "cuda", "coda",
               "kuttar", "kuttaa", "sasa"}
_G_BL_EXACT -= {"sasa", "hijra", "pod", "nangi", "lora", "gaar", "sali", "shali", "salir", "shalir"}   # too many innocent uses
# Strong roots: caught even when glued inside a longer word
_G_EN_CONTAINS = ["fuck", "motherfuck", "bitch", "asshole", "bastard", "dumbass", "jackass",
                  "madarchod", "madarchud", "bokachod", "bhenchod", "behenchod", "bhosdike", "bhosdika"]

# Bangla script
_G_BN_PREFIX = _G_N(["চুদ", "চোদ", "খানকি", "খানকী", "হারামি", "হারামী", "হারামজাদা", "হারামজাদী",
                     "হারামখোর", "কুত্তা", "শুয়োর", "শূয়োর", "শুয়ার", "শুওর", "গান্ডু", "গাণ্ডু",
                     "বেশ্যা", "বেজন্মা", "চুতমারানি", "চোতমারানি", "ভোসডি", "ভোদাই",
                     "শালা", "শালার", "সালা", "সালার", "শা্লা", "বাইনচোদ", "বেনচোদ", "ভেনচোদ",
                     "চুদি", "চুদা", "লাওড়া", "লাউড়া", "খানকির", "মাগীর", "মাগির"])
_G_BN_CONTAINS = _G_N(["মাদারচোদ", "মাদারচুদ", "বোকাচোদ", "বোকাচুদ", "মাদারচুত"])
_G_BN_EXACT = set(_G_N(["মাগি", "মাগী", "মাগির", "মাগীর", "মাগিরা", "মাগীরা", "বাল", "বালের", "বাল্",
                        "ধোন", "পোদ", "পোঁদ", "গাঁড়", "গাঁড়ের", "ভোদা", "ফাক", "ফাকিং", "শিট"]))

_G_ZW = re.compile("[\u200b-\u200f\u202a-\u202e\u2060\ufeff\u00ad]")
_G_TOKEN = re.compile(r"[\u0980-\u09FF]+|[a-z0-9@$*]+")
_G_SEP = r"[\s.\-_#*+~^|/\\,'`\"!?:;=<>(){}\[\]&%$@\u2022\u00b7\u2022\u30fb]"
_G_BN_UNIT_RUN = re.compile(r"(?<![\u0980-\u09FF])(?:[\u0980-\u09FF]{1,2}" + _G_SEP + r"+){1,}[\u0980-\u09FF]{1,2}(?![\u0980-\u09FF])")
_G_SPACED2 = re.compile(r"(?<![a-z])(?:[a-z]" + _G_SEP + r"+){2,}[a-z](?![a-z])")
_G_STAR = re.compile(r"[A-Za-z\u0980-\u09FF]\*+[A-Za-z\u0980-\u09FF]|[A-Za-z\u0980-\u09FF]\*{3,}")
_G_LEET = str.maketrans({"@": "a", "$": "s", "0": "o", "1": "i", "3": "e", "4": "a", "5": "s", "7": "t"})


def _g_shrink(s, keep):
    """Collapse runs of 3+ identical letters (fuuuuck) to `keep` letters."""
    return re.sub(r"(.)\1{2,}", lambda m: m.group(1) * keep, s)


def _g_latin_bad(letters):
    if not letters or letters in ("shitake", "shiitake"):
        return False
    for cand in {letters, _g_shrink(letters, 1), _g_shrink(letters, 2)}:
        if cand in _G_EN_EXACT or cand in _G_BL_EXACT:
            return True
        if cand.startswith(tuple(_G_EN_PREFIX)) or cand.startswith(tuple(_G_BL_PREFIX)):
            return True
        if len(cand) >= 5 and any(r in cand for r in _G_EN_CONTAINS):
            return True
    return False


def _g_bn_bad(tok):
    if not tok:
        return False
    if tok in _G_BN_EXACT:
        return True
    for s in _G_BN_PREFIX:
        if tok.startswith(s) and tok[len(s):len(s) + 1] != "\u09cd":   # চোদ্দ is not a bad word
            return True
    return any(s in tok for s in _G_BN_CONTAINS)


def _g_token_bad(tok):
    """tok = one piece of text (may still contain symbols such as f#ck, s.a.l.a, চু#দ)."""
    if re.match(r"[\u0980-\u09FF]", tok):
        return _g_bn_bad(tok)
    for variant in {tok, tok.translate(_G_LEET)}:
        if _g_latin_bad(re.sub(r"[^a-z]", "", variant)):
            return True
    return False


def _g_chunk_bad(chunk):
    """A whitespace-free chunk with ANY symbols mixed in: strip every symbol and test again."""
    bn = "".join(re.findall(r"[\u0980-\u09FF]+", chunk))
    if len(bn) >= 2 and _g_bn_bad(bn):
        return True
    lat = re.sub(r"[^a-z0-9@$!+]", "", re.sub(r"[\u0980-\u09FF]", "", chunk))
    if len(lat) >= 2:
        for variant in {lat, lat.translate(_G_LEET), lat.translate(_G_LEET).replace("!", "i").replace("+", "t")}:
            if _g_latin_bad(re.sub(r"[^a-z]", "", variant)):
                return True
    # a symbol standing in for a vowel:  sh#t, f#ck, b@stard, a$$hole ...
    plain = re.sub(r"[\u0980-\u09FF]", "", chunk)
    if re.search(r"[^a-z0-9]", plain) and re.search(r"[a-z]", plain):
        for v in "aeiou":
            if _g_latin_bad(re.sub(r"[^a-z]", "", re.sub(r"[^a-z0-9]+", v, plain).translate(_G_LEET))):
                return True
    return False


_G_SUFFIX = {"", "s", "es", "ed", "er", "ers", "ing", "in", "y", "ty", "head", "face", "i", "ir", "ar", "a",
             "r", "e", "o", "ri", "ni", "bo", "bi", "is", "ish", "ia", "iya", "na", "on", "ona", "ke", "ra",
             "der", "ier", "ar", "ara", "ay", "ey", "er", "ere", "eri", "ori"}


def _g_latin_whole(cand):
    """For words that were typed in pieces (ma dar chod): the glued text must BE a bad word
    (optionally + a short ending) - not just start with one, so 'a bit chilly' stays safe."""
    for c in {cand, _g_shrink(cand, 1), _g_shrink(cand, 2)}:
        if c in _G_EN_EXACT or c in _G_BL_EXACT:
            return True
        for root in _G_ALL_ROOTS:
            if c.startswith(root) and c[len(root):] in _G_SUFFIX:
                return True
    return False


_G_ALL_ROOTS = sorted(set(_G_EN_PREFIX + _G_BL_PREFIX + _G_EN_CONTAINS), key=len, reverse=True)


def _g_window_bad(low):
    """Bad word broken into several pieces with spaces:  ma dar  chod / চু দ / মাদার  চোদ"""
    toks = low.split()
    lat, bn = [], []
    for t in toks:
        l = re.sub(r"[^a-z]", "", t.translate(_G_LEET)) if not re.search(r"[\u0980-\u09FF]", t) else ""
        b = "".join(re.findall(r"[\u0980-\u09FF]+", t)) if not re.search(r"[a-z]", t) else ""
        lat.append(l)
        bn.append(b)
    for seq, is_bn in ((lat, False), (bn, True)):
        pieces = [x for x in seq if x]                # symbol-only tokens (# - .) are simply skipped
        for i in range(len(pieces)):
            acc = ""
            for k in range(i, min(i + (6 if is_bn else 5), len(pieces))):
                if len(pieces[k]) > (5 if is_bn else 7):
                    break
                acc += pieces[k]
                if k == i or len(acc) > 16:
                    continue
                if (_g_bn_bad(acc) if is_bn else _g_latin_whole(acc)):
                    return True
    return False


def guard_is_profane(text):
    if not text:
        return False
    t = _G_ZW.sub("", unicodedata.normalize("NFC", text))
    if _G_STAR.search(t):                      # f*ck, ম***ি, f*** ...
        return True
    low = t.lower()
    # letters spread out with any separator:  f u c k / f.u.c.k / f # c k / চু দ / চু#দ
    spaced = _G_SPACED2.sub(lambda m: re.sub(_G_SEP, "", m.group(0)), low)
    spaced = _G_BN_UNIT_RUN.sub(lambda m: re.sub(_G_SEP, "", m.group(0)), spaced)
    for text_variant in {low, spaced}:
        if any(_g_token_bad(tok) for tok in _G_TOKEN.findall(text_variant)):
            return True
        if any(_g_chunk_bad(ch) for ch in text_variant.split()):
            return True
        if _g_window_bad(text_variant):
            return True
    return False


# --------------------------------------------------------------------------
# Link detection
# --------------------------------------------------------------------------
_G_URL_RE = re.compile(r"(?i)(?:https?://|ftp://|tg://|www\.|(?<![\w])(?:t|telegram)\.(?:me|dog)\b)")
_G_DOMAIN_RE = re.compile(
    r"(?i)(?<![\w@.-])(?:[a-z0-9][a-z0-9-]{0,62}\.)+"
    r"(?:com|net|org|io|me|xyz|info|link|site|online|app|club|top|shop|live|tk|ml|ga|cf|gq|ru|cc|ly|gl|bd|biz|store|tech|vip|fun|icu|click|pw|ws)"
    r"(?![\w-])")


def _g_api(method, payload):
    """Direct Telegram call that returns the JSON even for 4xx answers (no slow retries)."""
    for attempt in range(2):
        try:
            r = tg_session.post(f"{BASE_URL}/{method}", json=payload, timeout=(10, 20))
            res = r.json()
        except Exception as ex:
            print(f"guard API error ({method}): {ex}")
            return {}
        ra = (res.get("parameters") or {}).get("retry_after")
        if ra and attempt == 0:
            time.sleep(min(int(ra), 8))
            continue
        return res
    return {}


def _guard_get_chat(ref, ttl=600):
    key = str(ref).lower()
    hit = _guard_chat_cache.get(key)
    now = time.time()
    if hit and now - hit[0] < ttl:
        return hit[1]
    res = _g_api("getChat", {"chat_id": ref})
    chat = res.get("result") if res.get("ok") else None
    _guard_chat_cache[key] = (now, chat)
    return chat


def guard_has_link(msg):
    text = msg.get("text") or msg.get("caption") or ""
    ents = msg.get("entities") or msg.get("caption_entities") or []
    checked = 0
    for e in ents:
        t = e.get("type")
        if t in ("url", "text_link"):
            return True
        if t == "mention" and checked < 3:                       # @channel / @group -> promotion
            checked += 1
            ref = text[e["offset"]:e["offset"] + e["length"]]
            c = _guard_get_chat(ref)
            if c and c.get("type") in ("channel", "group", "supergroup"):
                return True
    if text and (_G_URL_RE.search(text) or _G_DOMAIN_RE.search(text)):
        return True
    return False


# --------------------------------------------------------------------------
# Storage helpers  (bot_settings["guard_data"] is saved with the normal settings)
# --------------------------------------------------------------------------
def _gd(cid):
    root = bot_settings.setdefault("guard_data", {})
    d = root.setdefault(str(cid), {})
    d.setdefault("users", {})
    d.setdefault("saved", {})
    d.setdefault("night", {})
    return d


def _guard_enabled(chat):
    allowed = [str(g).strip().lower() for g in bot_settings.get("api_groups", [])]
    uname = ("@" + chat["username"]).lower() if chat.get("username") else ""
    return str(chat["id"]) in allowed or (bool(uname) and uname in allowed)


def _guard_group_ids():
    ids = []
    for g in bot_settings.get("api_groups", []):
        g = str(g).strip()
        if re.fullmatch(r"-?\d+", g):
            ids.append(int(g))
        else:
            c = _guard_get_chat(g)
            if c and c.get("id"):
                ids.append(c["id"])
    return ids


def _g_name(user):
    return ((user.get("first_name") or "") + " " + (user.get("last_name") or "")).strip() or "User"


def _g_mention(rec):
    return f'<a href="tg://user?id={rec["id"]}">{html.escape(rec.get("name") or "User")}</a>'


def _g_time(ts):
    return datetime.fromtimestamp(int(ts) + GUARD_TZ_HOURS * 3600, _g_tz.utc).strftime("%d-%m-%Y, %I:%M %p")


def _guard_touch(cid, user, ts, joined=False):
    if not user or user.get("is_bot") or not user.get("id"):
        return
    users = _gd(cid)["users"]
    uid = str(user["id"])
    rec = users.get(uid)
    changed = False
    if rec is None:
        rec = {"id": user["id"], "first_seen": int(ts)}
        users[uid] = rec
        changed = True
    elif not rec.get("first_seen") and not rec.get("joined"):
        rec["first_seen"] = int(ts)
        changed = True
    name, uname = _g_name(user), user.get("username") or ""
    if rec.get("name") != name:
        rec["name"] = name
        changed = True
    if rec.get("username") != uname:
        rec["username"] = uname
        changed = True
    if joined and rec.get("joined") != int(ts):
        rec["joined"] = int(ts)
        changed = True
    if changed:
        save_db()


def _guard_find_user(cid, ref):
    ref = (ref or "").strip()
    if not ref:
        return None
    users = _gd(cid)["users"]
    if re.fullmatch(r"\d{5,}", ref):
        return users.get(ref) or {"id": int(ref), "name": ref, "username": ""}
    ref = ref.lstrip("@").lower()
    for rec in users.values():
        if (rec.get("username") or "").lower() == ref:
            return rec
    return None


_G_MEMBER_STATUS = ("creator", "administrator", "member")


def _guard_live_member(cid, uid):
    """Asks Telegram directly - works for ANY current member, even if the user never
    messaged the group or never started the bot.
    Returns (state, user_dict):  state = "member" | "not_member" | "unknown"."""
    res = _g_api("getChatMember", {"chat_id": cid, "user_id": uid})
    if not res.get("ok"):
        desc = (res.get("description") or "").lower()
        if "user not found" in desc or "participant_id_invalid" in desc:
            return "not_member", None
        return "unknown", None
    cm = res.get("result") or {}
    status = cm.get("status")
    user = cm.get("user") or {}
    if status in _G_MEMBER_STATUS or (status == "restricted" and cm.get("is_member")):
        return "member", user
    return "not_member", user


def _guard_remember(cid, user):
    """Saves name/username so later @username searches work too (no fake dates)."""
    if not user or user.get("is_bot") or not user.get("id"):
        return
    users = _gd(cid)["users"]
    uid = str(user["id"])
    rec = users.get(uid)
    name, uname = _g_name(user), user.get("username") or ""
    if rec is None:
        users[uid] = {"id": user["id"], "name": name, "username": uname}
        save_db()
    elif rec.get("name") != name or rec.get("username") != uname:
        rec["name"], rec["username"] = name, uname
        save_db()


def _guard_search_member(cid, msg, arg):
    """/search backend. Shows the profile / User ID of ANY user - in the group or not."""
    rp = msg.get("reply_to_message")
    if rp and rp.get("from") and not rp.get("sender_chat"):
        u = rp["from"]
        return {"id": u["id"], "name": _g_name(u), "username": u.get("username") or ""}, None
    ref = (arg or "").strip()
    if not ref:
        return None, "usage"
    if re.fullmatch(r"\d{5,}", ref):
        known = _gd(cid)["users"].get(ref)
        if known:
            return known, None
        res = _g_api("getChat", {"chat_id": int(ref)})
        chat = res.get("result") if res.get("ok") else None
        if chat:
            return _guard_chat_rec(chat), None
        return {"id": int(ref), "name": ref, "username": ""}, None
    uname = ref.lstrip("@")
    known = _guard_find_user(cid, uname)
    if known:
        return known, None
    rec = _resolve_username_mtproto(uname)                           # works for any public username
    if rec:
        return rec, None
    res = _g_api("getChat", {"chat_id": "@" + uname})                # fallback (channels / groups / known users)
    chat = res.get("result") if res.get("ok") else None
    if chat:
        return _guard_chat_rec(chat), None
    return None, "notfound"


# --------------------------------------------------------------------------
# @username -> ID.  The normal Bot API CANNOT do this for ordinary users, so the bot
# also logs in over MTProto (Telethon) with its own bot token, which CAN resolve any
# public username.  Needs  TG_API_ID + TG_API_HASH  (free from https://my.telegram.org)
# and  pip install telethon.
# --------------------------------------------------------------------------
TG_API_ID = os.environ.get("TG_API_ID", "").strip()
TG_API_HASH = os.environ.get("TG_API_HASH", "").strip()
_resolver = {"loop": None, "client": None, "lock": threading.Lock(), "failed": False}
_resolver_cache = {}


def _resolver_start():
    import asyncio
    from telethon import TelegramClient
    from telethon.sessions import StringSession
    loop = asyncio.new_event_loop()
    ready = threading.Event()
    box = {}

    def runner():
        asyncio.set_event_loop(loop)
        async def boot():
            c = TelegramClient(StringSession(bot_settings.get("resolver_session", "")), int(TG_API_ID), TG_API_HASH, loop=loop)
            await c.start(bot_token=TOKEN)
            bot_settings["resolver_session"] = c.session.save()
            save_db()
            box["client"] = c
        try:
            loop.run_until_complete(boot())
        except Exception as ex:
            box["error"] = ex
        ready.set()
        if "client" in box:
            loop.run_forever()

    threading.Thread(target=runner, daemon=True).start()
    ready.wait(40)
    if "client" not in box:
        raise RuntimeError(box.get("error") or "Telethon start timeout")
    _resolver["loop"], _resolver["client"] = loop, box["client"]


def _resolve_username_mtproto(username):
    """Returns {"id","name","username"} or None."""
    if not (TG_API_ID and TG_API_HASH) or _resolver["failed"]:
        return None
    key = username.lower()
    hit = _resolver_cache.get(key)
    if hit and time.time() - hit[0] < 3600:
        return hit[1]
    try:
        import asyncio
        with _resolver["lock"]:
            if _resolver["client"] is None:
                _resolver_start()
        fut = asyncio.run_coroutine_threadsafe(_resolver["client"].get_entity(username), _resolver["loop"])
        ent = fut.result(timeout=20)
        name = ((getattr(ent, "first_name", "") or "") + " " + (getattr(ent, "last_name", "") or "")).strip() \
            or getattr(ent, "title", "") or "User"
        rec = {"id": ent.id, "name": name, "username": getattr(ent, "username", None) or username}
        if type(ent).__name__ in ("Channel", "Chat") and rec["id"] > 0:      # Bot API style id for channels/groups
            rec["id"] = int("-100" + str(rec["id"]))
        _resolver_cache[key] = (time.time(), rec)
        return rec
    except ImportError:
        _resolver["failed"] = True
        print("⚠️ Username lookup: 'telethon' is not installed (pip install telethon)")
    except Exception as ex:
        if type(ex).__name__ in ("UsernameNotOccupiedError", "UsernameInvalidError", "ValueError"):
            _resolver_cache[key] = (time.time(), None)               # username really does not exist
        else:
            print(f"⚠️ Username lookup error for @{username}: {ex}")
    return None


def _guard_chat_rec(chat):
    name = ((chat.get("first_name") or "") + " " + (chat.get("last_name") or "")).strip() \
        or chat.get("title") or "User"
    return {"id": chat["id"], "name": name, "username": chat.get("username") or ""}


def _g_say(cid, text, reply_to=None):
    payload = {"chat_id": cid, "text": text, "parse_mode": "HTML", "disable_web_page_preview": True}
    if reply_to:
        payload.update({"reply_to_message_id": reply_to, "allow_sending_without_reply": True})
    return _send_with_fallback("sendMessage", payload, text)


def _guard_chat_admin(cid, uid):
    if is_admin(uid):
        return True
    key, now = (cid, uid), time.time()
    hit = _guard_admin_cache.get(key)
    if hit and now - hit[0] < 60:
        return hit[1]
    res = _g_api("getChatMember", {"chat_id": cid, "user_id": uid})
    ok = bool(res.get("ok")) and (res.get("result") or {}).get("status") in ("creator", "administrator")
    _guard_admin_cache[key] = (now, ok)
    return ok


def _guard_exempt(msg):
    """Admins, the group itself (anonymous admin), the linked channel and bots are never filtered."""
    chat, frm, sc = msg["chat"], msg.get("from") or {}, msg.get("sender_chat")
    if sc:
        if sc.get("id") == chat["id"]:
            return True
        linked = (_guard_get_chat(chat["id"]) or {}).get("linked_chat_id")
        return bool(linked and sc.get("id") == linked)
    if frm.get("is_bot"):
        return True
    return bool(frm.get("id")) and _guard_chat_admin(chat["id"], frm["id"])


def _guard_can_command(msg):
    sc = msg.get("sender_chat")
    if sc:
        return sc.get("id") == msg["chat"]["id"]          # anonymous admin
    frm = msg.get("from") or {}
    return bool(frm.get("id")) and _guard_chat_admin(msg["chat"]["id"], frm["id"])


def _guard_delete(cid, mid):
    res = _g_api("deleteMessage", {"chat_id": cid, "message_id": mid})
    if not res.get("ok") and cid not in _guard_warned_delete:
        _guard_warned_delete.add(cid)
        print(f"⚠️ Guard: cannot delete in {cid}: {res.get('description')} (give the bot admin + delete permission)")


_guard_warn_last = {}


def _guard_warn_profanity(msg):
    """Right after a swear word is removed: tell the sender (tagged)."""
    cid = msg["chat"]["id"]
    frm = msg.get("from") or {}
    if not frm.get("id"):
        return
    now = time.time()
    if now - _guard_warn_last.get((cid, frm["id"]), 0) < 3:     # no spam if they send many in a row
        return
    _guard_warn_last[(cid, frm["id"])] = now
    rec = {"id": frm["id"], "name": _g_name(frm)}
    _g_say(cid, f"{_g_mention(rec)} কিরে চুদন গালি নিষেধ 😏")


def _guard_violation(msg):
    text = msg.get("text") or msg.get("caption") or ""
    if not text:
        return None
    if guard_has_link(msg):
        return "link"
    if guard_is_profane(text):
        return "profanity"
    return None


# --------------------------------------------------------------------------
# Saved messages (/add /rc /rm)
# --------------------------------------------------------------------------
_G_MEDIA = {"photo": "sendPhoto", "video": "sendVideo", "document": "sendDocument", "audio": "sendAudio",
            "voice": "sendVoice", "animation": "sendAnimation", "sticker": "sendSticker",
            "video_note": "sendVideoNote"}


def _guard_extract_saved(rp, name):
    item = {"name": name, "saved_at": int(time.time())}
    if rp.get("text"):
        item.update(type="text", text=rp["text"], entities=rp.get("entities") or [])
        return item
    if rp.get("photo"):
        item.update(type="photo", file_id=rp["photo"][-1]["file_id"])
    else:
        for kind in ("animation", "video", "audio", "voice", "document", "sticker", "video_note"):
            if rp.get(kind):
                item.update(type=kind, file_id=rp[kind]["file_id"])
                break
        else:
            return None
    if rp.get("caption"):
        item["caption"] = rp["caption"]
        item["caption_entities"] = rp.get("caption_entities") or []
    return item


def _guard_send_saved(cid, item, reply_to=None):
    payload = {"chat_id": cid}
    if reply_to:
        payload.update({"reply_to_message_id": reply_to, "allow_sending_without_reply": True})
    kind = item.get("type")
    if kind == "text":
        method = "sendMessage"
        payload["text"] = item["text"]
        payload["disable_web_page_preview"] = True
        if item.get("entities"):
            payload["entities"] = item["entities"]
    elif kind in _G_MEDIA:
        method = _G_MEDIA[kind]
        payload[kind] = item["file_id"]
        if item.get("caption"):
            payload["caption"] = item["caption"]
            if item.get("caption_entities"):
                payload["caption_entities"] = item["caption_entities"]
    else:
        return {}
    return _g_api(method, payload)


def _guard_trigger(msg, cid, text):
    saved = _gd(cid)["saved"]
    if not saved or not text:
        return False
    low = text.lower()
    for key in sorted(saved, key=len, reverse=True):
        pat = r"(?<![A-Za-z0-9_\u0980-\u09FF])" + re.escape(key) + r"(?![A-Za-z0-9_\u0980-\u09FF])"
        if re.search(pat, low):
            now = time.time()
            if now - _guard_trigger_last.get((cid, key), 0) < GUARD_TRIGGER_COOLDOWN:
                return True
            _guard_trigger_last[(cid, key)] = now
            _guard_send_saved(cid, saved[key], msg.get("message_id"))
            return True
    return False


# --------------------------------------------------------------------------
# Mute / ban helpers
# --------------------------------------------------------------------------
def _guard_mute_all(cid):
    d = _gd(cid)
    info = _g_api("getChat", {"chat_id": cid})
    cur = (info.get("result") or {}).get("permissions") if info.get("ok") else None
    if cur and cur.get("can_send_messages"):
        d["perm_backup"] = cur          # remember how the group was before muting
        save_db()
    res = _g_api("setChatPermissions", {"chat_id": cid, "permissions": _G_NOPERM,
                                         "use_independent_chat_permissions": True})
    return bool(res.get("ok")), res.get("description", "")


def _guard_unmute_all(cid):
    d = _gd(cid)
    perm = dict(_G_GROUP_DEFAULT)
    backup = d.get("perm_backup") or {}
    if backup.get("can_send_messages"):
        perm.update({k: v for k, v in backup.items() if isinstance(v, bool)})
    res = _g_api("setChatPermissions", {"chat_id": cid, "permissions": perm,
                                         "use_independent_chat_permissions": True})
    return bool(res.get("ok")), res.get("description", "")


def _g_target(cid, msg, arg):
    rp = msg.get("reply_to_message")
    if rp and rp.get("from") and not rp.get("sender_chat"):
        u = rp["from"]
        return {"id": u["id"], "name": _g_name(u), "username": u.get("username") or ""}
    return _guard_find_user(cid, arg)


def _guard_user_card(rec):
    uname = f"@{html.escape(rec['username'])}" if rec.get("username") else "নেই"
    lines = [f"👤 <b>নাম:</b> {_g_mention(rec)}",
             f"🔗 <b>Username:</b> {uname}",
             f"🆔 <b>User ID:</b> <code>{rec['id']}</code>"]
    if rec.get("joined"):
        lines.append(f"📅 <b>গ্রুপে জয়েন:</b> {_g_time(rec['joined'])}")
    elif rec.get("first_seen"):
        lines.append(f"📅 <b>প্রথম দেখা গেছে:</b> {_g_time(rec['first_seen'])}\n"
                     f"<i>(জয়েনের তারিখ বট পায়নি — বট আসার আগে জয়েন করেছেন)</i>")
    return "\n".join(lines)


_G_ADMIN_CMDS = {"search", "serch", "add", "rm", "mute", "unmute", "ban", "unban"}
_G_ALL_CMDS = _G_ADMIN_CMDS | {"my", "rc"}


def _guard_command(msg, text):
    chat = msg["chat"]
    cid, mid = chat["id"], msg["message_id"]
    first = text.split()[0]
    cmd, _, botname = first[1:].partition("@")
    cmd = cmd.lower()
    if cmd not in _G_ALL_CMDS:
        return False
    if botname and BOT_USERNAME and botname.lower() != BOT_USERNAME.lower():
        return False
    arg = text[len(first):].strip()
    frm = msg.get("from") or {}

    if cmd in _G_ADMIN_CMDS and not _guard_can_command(msg):
        return True                                           # silently ignore non-admins

    if cmd == "my":
        if not frm.get("id"):
            return True
        _guard_touch(cid, frm, msg["date"])
        _g_say(cid, _guard_user_card(_gd(cid)["users"][str(frm["id"])]), mid)

    elif cmd in ("search", "serch"):
        rec, err = _guard_search_member(cid, msg, arg)
        if rec:
            _g_say(cid, _guard_user_card(rec), mid)
        elif err == "usage":
            _g_say(cid, "ℹ️ ব্যবহার: <code>/search @username</code> বা <code>/search User_ID</code> "
                        "(অথবা কারো মেসেজে রিপ্লাই করে লিখুন)", mid)
        else:
            _g_say(cid, "⚠️ এই username পাওয়া গেল না। Username ঠিক আছে কিনা দেখুন, অথবা কারো মেসেজে "
                        "রিপ্লাই করে <code>/search</code> দিন।", mid)

    elif cmd == "add":
        rp = msg.get("reply_to_message")
        name = arg.strip()
        if not rp or not name:
            _g_say(cid, "ℹ️ কোনো মেসেজ/ভিডিও/ফাইলে রিপ্লাই করে লিখুন: <code>/add নাম</code>", mid)
            return True
        item = _guard_extract_saved(rp, name)
        if not item:
            _g_say(cid, "⚠️ এই ধরনের মেসেজ সেভ করা যায় না।", mid)
            return True
        key = name.lower()
        existed = key in _gd(cid)["saved"]
        _gd(cid)["saved"][key] = item
        save_db()
        _g_say(cid, f"✅ {'আপডেট' if existed else 'সেভ'} হয়েছে: <code>{html.escape(name)}</code>", mid)

    elif cmd == "rc":
        saved = _gd(cid)["saved"]
        if not saved:
            _g_say(cid, "📭 কিছুই সেভ করা নেই।", mid)
        else:
            lines = [f"• <code>{html.escape(v.get('name') or k)}</code>" for k, v in saved.items()]
            _g_say(cid, "📂 <b>সেভ করা লিস্ট</b> (ট্যাপ করলে কপি হবে)\n" + "\n".join(lines)[:3800], mid)

    elif cmd == "rm":
        key = arg.strip().lower()
        if key and _gd(cid)["saved"].pop(key, None) is not None:
            save_db()
            _g_say(cid, f"🗑 রিমুভ হয়েছে: <code>{html.escape(arg.strip())}</code>", mid)
        else:
            _g_say(cid, "⚠️ এই নামে কিছু সেভ করা নেই। (<code>/rm নাম</code>)", mid)

    elif cmd in ("mute", "unmute") and arg.lower() == "all":
        if cmd == "mute":
            ok, err = _guard_mute_all(cid)
            _g_say(cid, "🔇 <b>সবাইকে মিউট করা হয়েছে।</b> এখন শুধু অ্যাডমিনরা লিখতে পারবেন।" if ok
                   else f"⚠️ মিউট করা যায়নি: {html.escape(err)}\n(বটকে অ্যাডমিন + Restrict permission দিন)", mid)
        else:
            ok, err = _guard_unmute_all(cid)
            _g_say(cid, "🔊 <b>গ্রুপ আনমিউট করা হয়েছে।</b> সবাই এখন মেসেজ করতে পারবেন।" if ok
                   else f"⚠️ আনমিউট করা যায়নি: {html.escape(err)}", mid)

    elif cmd in ("mute", "unmute", "ban", "unban"):
        rec = _g_target(cid, msg, arg)
        if not rec:
            _g_say(cid, f"ℹ️ কারো মেসেজে রিপ্লাই করে <code>/{cmd}</code> লিখুন।" +
                   ("\nসবাইকে: <code>/mute All</code> / <code>/unmute All</code>" if cmd in ("mute", "unmute") else ""), mid)
            return True
        uid = rec["id"]
        if cmd == "mute":
            res = _g_api("restrictChatMember", {"chat_id": cid, "user_id": uid, "permissions": _G_NOPERM,
                                                "use_independent_chat_permissions": True,
                                                "until_date": int(time.time()) + GUARD_USER_MUTE_SEC})
            done = f"🔇 {_g_mention(rec)} কে <b>১ ঘণ্টার</b> জন্য মিউট করা হয়েছে।"
        elif cmd == "unmute":
            res = _g_api("restrictChatMember", {"chat_id": cid, "user_id": uid, "permissions": _G_GROUP_DEFAULT,
                                                "use_independent_chat_permissions": True})
            done = f"🔊 {_g_mention(rec)} কে আনমিউট করা হয়েছে।"
        elif cmd == "ban":
            res = _g_api("banChatMember", {"chat_id": cid, "user_id": uid})
            done = f"🚫 {_g_mention(rec)} কে ব্যান করা হয়েছে।"
        else:
            res = _g_api("unbanChatMember", {"chat_id": cid, "user_id": uid, "only_if_banned": True})
            done = f"✅ {_g_mention(rec)} কে আনব্যান করা হয়েছে।"
        _g_say(cid, done if res.get("ok") else f"⚠️ হয়নি: {html.escape(res.get('description', 'unknown error'))}", mid)
    return True


# --------------------------------------------------------------------------
# Entry points
# --------------------------------------------------------------------------
def guard_process_message(msg):
    """Returns True when the message was fully handled here (deleted / command / saved reply)."""
    chat = msg["chat"]
    if not _guard_enabled(chat):
        return False
    cid = chat["id"]

    for u in msg.get("new_chat_members") or []:
        _guard_touch(cid, u, msg["date"], joined=True)
    frm = msg.get("from") or {}
    if frm.get("id") and not msg.get("sender_chat"):
        _guard_touch(cid, frm, msg["date"])

    text = msg.get("text") or msg.get("caption") or ""
    if not text:
        return False

    kind = _guard_violation(msg)
    if kind and not _guard_exempt(msg):
        _guard_delete(cid, msg["message_id"])
        if kind == "profanity":
            _guard_warn_profanity(msg)
        return True

    if text.startswith("/") and msg.get("text") and _guard_command(msg, text):
        return True
    if not text.startswith("/") and _guard_trigger(msg, cid, text):
        return True
    return False


def guard_handle_chat_member(upd):
    """Join/leave updates - records new members even when Telegram hides the 'joined' service message."""
    chat = upd.get("chat") or {}
    if chat.get("type") not in ("group", "supergroup") or not _guard_enabled(chat):
        return
    new = upd.get("new_chat_member") or {}
    old = upd.get("old_chat_member") or {}
    now_in = new.get("status") in _G_MEMBER_STATUS or (new.get("status") == "restricted" and new.get("is_member"))
    was_in = old.get("status") in _G_MEMBER_STATUS or (old.get("status") == "restricted" and old.get("is_member"))
    if now_in:
        _guard_touch(chat["id"], new.get("user"), upd.get("date") or int(time.time()), joined=not was_in)


def guard_handle_edited(msg):
    """An edit must not be a way around the filter."""
    chat = msg.get("chat") or {}
    if chat.get("type") not in ("group", "supergroup") or not _guard_enabled(chat):
        return
    kind = _guard_violation(msg)
    if kind and not _guard_exempt(msg):
        _guard_delete(chat["id"], msg["message_id"])
        if kind == "profanity":
            _guard_warn_profanity(msg)


NIGHT_NOTICE = ("🌙 <b>রাত ১০টা বেজেছে!</b>\nগ্রুপ অটোমেটিক মিউট করা হলো। "
                "আজকের মতো গ্রুপ অফ, সকাল ৬টায় অটোমেটিক ওপেন হয়ে যাবে। ধন্যবাদ।")
MORNING_NOTICE = ("☀️ <b>শুভ সকাল!</b>\nসকাল ৬টা বেজেছে, গ্রুপ আনমিউট করা হয়েছে। "
                  "এখন সবাই মেসেজ করতে পারবেন।")


def _guard_schedule_tick():
    now_bd = datetime.fromtimestamp(time.time() + GUARD_TZ_HOURS * 3600, _g_tz.utc)
    hour = now_bd.hour
    in_night = hour >= GUARD_NIGHT_START or hour < GUARD_NIGHT_END
    night_date = now_bd.date() if hour >= GUARD_NIGHT_START else (now_bd - timedelta(days=1)).date()
    nid = night_date.isoformat()
    for cid in _guard_group_ids():
        st = _gd(cid)["night"]
        if in_night:
            if st.get("muted_id") != nid:                     # once per night -> a manual /unmute All is respected
                ok, err = _guard_mute_all(cid)
                if ok:
                    st["muted_id"] = nid
                    save_db()
                    _g_say(cid, NIGHT_NOTICE)
                else:
                    print(f"Guard night-mute failed in {cid}: {err}")
        elif st.get("muted_id") and st.get("unmuted_id") != st.get("muted_id"):
            ok, err = _guard_unmute_all(cid)
            if ok:
                st["unmuted_id"] = st["muted_id"]
                save_db()
                _g_say(cid, MORNING_NOTICE)
            else:
                print(f"Guard morning-unmute failed in {cid}: {err}")


def guard_scheduler_thread():
    while True:
        try:
            _guard_schedule_tick()
        except Exception as ex:
            print(f"Guard scheduler error: {ex}")
        time.sleep(20)


def _seed_env_provider_keys():
    changed = False
    for env_names, setting_key in (
        (("STEX_CONSOLE_KEYS", "STEX_API_KEYS"), "stex_keys"),
        (("MK_API_KEYS", "MK_KEYS"), "mk_keys"),
        (("SL_API_KEYS", "SL_KEYS"), "sl_keys"),
    ):
        raw_vals = []
        for en in env_names:
            v = os.environ.get(en, "").strip()
            if v:
                raw_vals.extend(re.split(r"[\s,;]+", v))
        cur = list(bot_settings.get(setting_key, []))
        for item in raw_vals:
            k = item.strip().strip("'\"")
            if k and k not in cur:
                cur.append(k)
                changed = True
        bot_settings[setting_key] = cur
    if changed:
        save_db()


_shutdown_done = False

def _send_auto_backup(reason="scheduled"):
    try:
        target_raw = os.environ.get("AUTO_BACKUP_CHAT_ID", "").strip()
        enabled = bool(bot_settings.get("auto_backup_on", bool(target_raw)))
        if not enabled:
            return
        target = int(target_raw) if target_raw.lstrip("-").isdigit() else OWNER_ID
        u_cnt = len(local_db_store.get("users", {}))
        t_bal = round(sum(float(v.get("balance", 0.0) or 0.0) for v in local_db_store.get("users", {}).values() if isinstance(v, dict)), 4)
        send_document(target, "bot_data.json", db.export_bytes())
        print(f"💾 Auto backup ({reason}) sent to {target} (users={u_cnt}, total_balance={t_bal})")
    except Exception as exc:
        print(f"⚠️ Auto backup ({reason}) failed: {exc}")

def auto_backup_thread():
    while True:
        time.sleep(6 * 3600)
        _send_auto_backup("auto")

def _graceful_shutdown(reason="exit"):
    global _shutdown_done
    if _shutdown_done:
        return
    _shutdown_done = True
    try:
        _sync_fs()
        _write_local_db()
    except Exception as exc:
        print(f"⚠️ Final DB flush error ({reason}): {exc}")
    if reason in ("SIGTERM", "SIGINT"):
        _send_auto_backup("restart")

def main():
    global BOT_USERNAME
    res = api_call("getMe")
    if res.get("ok"): BOT_USERNAME = res["result"]["username"]
    print(f"🤖 Bot is starting... @{BOT_USERNAME}")
    
    migrate_api_default_on()
    load_api_keys()
    _seed_env_provider_keys()
    print("✅ API key format: RCHUBKEY + 7 digits (15 chars) — new main.py is running")
    if IS_CHILD:
        apply_inherited_settings()
        threading.Thread(target=child_sync_thread, daemon=True).start()
    else:
        atexit.register(stop_all_children)
        atexit.register(lambda: _graceful_shutdown("atexit"))
        for _sig, _name in ((signal.SIGTERM, "SIGTERM"), (signal.SIGINT, "SIGINT")):
            try:
                def _on_sig(_signum, _frame, _n=_name):
                    _graceful_shutdown(_n)
                    sys.exit(0)
                signal.signal(_sig, _on_sig)
            except Exception:
                pass
    apply_premium_pack()
    threading.Thread(target=api_cleanup_thread, daemon=True).start()
    threading.Thread(target=api_flush_thread, daemon=True).start()
    threading.Thread(target=global_sms_listener, daemon=True).start()
    threading.Thread(target=sl_listener, daemon=True).start()
    threading.Thread(target=mk_listener, daemon=True).start()
    threading.Thread(target=console_forward_listener, daemon=True).start()
    if not IS_CHILD:
        threading.Thread(target=nexor_listener, daemon=True).start()
    threading.Thread(target=start_health_check_server, daemon=True).start()
    threading.Thread(target=leaderboard_auto_refresh_thread, daemon=True).start()
    threading.Thread(target=guard_scheduler_thread, daemon=True).start()
    threading.Thread(target=auto_backup_thread, daemon=True).start()
    print("📡 Background APIs & Global SMS Listener Started!")
    try:
        _p = os.environ.get("PORT") or os.environ.get("SERVER_PORT") or "10000"
        print(f"🌐 [BASEURL-v3] Base URL: {api_base_full()}  (server port {_p})")
    except Exception as _e:
        print(f"Base URL print error: {_e}")

    # 🌟 PRO-LEVEL FAST SYSTEM: 500 Workers Pool
    # Telegram rate limits are easier to respect with a
    # bounded pool than with hundreds of simultaneous handler threads.
    executor = ThreadPoolExecutor(max_workers=64)
    
    offset = None
    while True:
        try:
            poll = {"timeout": 50, "allowed_updates": ["message", "edited_message", "callback_query", "chat_member"]}
            if offset is not None:
                poll["offset"] = offset
            updates = api_call("getUpdates", poll)
            if updates and "result" in updates:
                for update in updates["result"]:
                    offset = update["update_id"] + 1
                    if "message" in update:
                        executor.submit(safe_handle_message, update["message"])
                    elif "callback_query" in update:
                        executor.submit(safe_handle_callback, update["callback_query"])
                    elif "edited_message" in update:
                        executor.submit(guard_handle_edited, update["edited_message"])
                    elif "chat_member" in update:
                        executor.submit(guard_handle_chat_member, update["chat_member"])
        except Exception as e:
            print(f"Update polling error: {e}")
            time.sleep(2)

def safe_handle_message(message):
    try:
        handle_message(message)
    except Exception as e:
        chat_id = message.get("chat", {}).get("id")
        print(f"Message handler error for {chat_id}: {e}")
        if chat_id:
            send_message(chat_id, "সাময়িক সার্ভার সমস্যার কারণে অনুরোধটি সম্পন্ন হয়নি। একটু পরে আবার চেষ্টা করুন।")

def safe_handle_callback(callback):
    try:
        handle_callback(callback)
    except Exception as e:
        callback_id = callback.get("id")
        chat_id = callback.get("message", {}).get("chat", {}).get("id")
        print(f"Callback handler error for {chat_id}: {e}")
        if callback_id:
            answer_callback(callback_id, "সাময়িক সমস্যা হয়েছে, আবার চেষ্টা করুন।", True)

if __name__ == "__main__":
    main()
