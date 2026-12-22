"""Mobile login: get an iOS-app access token (for likes_fetcher_mobile.py) from
an account's username, password and TOTP secret, the same way the Facebook
iOS app's login screen does it (reverse-engineered from a captured login,
login.har, and the app's own .ipa).

TEST TOOL. Built from one captured login and not yet proven on more than a
handful of accounts. A wrong guess here (bad key, bad field) does not fail
quietly - it looks like a failed login attempt to Facebook, which is exactly
what gets an account flagged. Test on throwaway / already-blocked accounts
first. No proxy is used unless you pass --proxy.

The password is encrypted in the client_input_params with Facebook's own
public key: AES-256-GCM encrypts the password, RSA-PKCS1v15 encrypts the
AES key, and both go to Facebook as "#PWD_WILDE:2:<timestamp>:<base64 of:
version, key_id, iv, rsa key length, rsa-encrypted key, GCM tag, GCM
ciphertext>". The key itself is not in the app - it rotates, and is fetched
fresh from graph.facebook.com/pwd_key_fetch (cached here per device_id for
its seconds_to_live), the same way the app's login screen does it on a cold
start.

If the account needs a TOTP code, the login response's "context" is first
rendered through the two_step_verification.entrypoint screen (some accounts
route straight to the code form; routing through this screen either way is
harmless and is needed for accounts with more than one 2FA method), then
two_step_verification.verify_code.async is sent with the code from --fakey
(base32 2FA secret). Either step can return the final access_token directly,
in which case the account had no 2FA step for this login.

    python3 mobile_login.py --username <id> --password <pwd> --fakey <2FA secret>
    python3 mobile_login.py --import-accounts accounts.txt   # pasted "name=...\\nusername=..." blocks -> DB, no login yet
    python3 mobile_login.py --db                              # log in every DB account that has no token yet
    python3 mobile_login.py --db --all                        # also re-login accounts that already have a token
    python3 mobile_login.py --username <id> --password <pwd> --fakey <k> --proxy http://user:pass@host:port

Accounts (username/password/fakey/proxy/device/token) live in the
mobile_accounts table (author_db.py), same Postgres as the rest of the
project - see schema.sql. --import-accounts adds/updates rows from pasted
"name=...\\nusername=...\\nproxy=host:port:user:pass" blocks without logging
in. --db then logs in whichever rows need it, reuses each account's saved
device identity (so repeat logins look like the same phone), and writes the
token/device/uid back to its row - likes_fetcher_mobile.py reads tokens from
there directly. --delay (default 8s) paces logins between accounts.

--accounts <file> / --username+--password+--fakey still work standalone
(no DB) for one-off testing; those write to mobile_tokens.jsonl instead.
"""
import argparse
import base64
import json
import os
import re
import struct
import sys
import time
import uuid

import pyotp
import requests
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import padding
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

import author_db

import likes_fetcher_mobile as mobile  # URL, USER_AGENT, CLIENT_DOC_ID, token_tag

PWD_SOURCE = "WILDE"          # this iOS app's password-field source tag
APP_AUTH = "OAuth 6628568379|c1e620fa708a1d5696fb991c1bde5662"  # the FBIOS app's own public client token
APP_VERSION = "756351453"      # FBBV of the captured app build
PWD_KEY_URL = "https://graph.facebook.com/pwd_key_fetch"
_key_cache = {}  # device_id -> (public_key_pem, key_id, fetched_at, seconds_to_live)


def fetch_password_key(device, session):
    """The CURRENT password-encryption key (rotates; cached per device_id for
    its seconds_to_live). Facebook does not embed this in the app - it is
    fetched fresh, the same way the app does on every cold start."""
    cached = _key_cache.get(device["device_id"])
    if cached and time.time() < cached[2] + cached[3] - 60:
        return cached[0], cached[1]
    params = {"app_version": APP_VERSION, "device_id": device["device_id"],
              "fb_api_caller_class": "FBPasswordEncryptionKeyFetchRequest",
              "fb_api_req_friendly_name": "FBPasswordEncryptionKeyFetchRequest:networkRequest",
              "flow": "controller_initialization", "format": "json", "locale": "en_GB",
              "machine_id": device["machine_id"], "pretty": "0", "sdk": "ios",
              "sdk_version": "3", "version": "2"}
    headers = {"User-Agent": mobile.USER_AGENT, "Authorization": APP_AUTH,
               "x-fb-friendly-name": "FBPasswordEncryptionKeyFetchRequest:networkRequest",
               "x-fb-http-engine": "Tigon/Liger", "x-fb-integrity-machine-id": device["machine_id"]}
    r = session.get(PWD_KEY_URL, params=params, headers=headers, timeout=20)
    data = r.json()
    if "public_key" not in data:
        raise LoginFailed(f"could not fetch the password key: {data}")
    pem, key_id, ttl = data["public_key"], data["key_id"], data.get("seconds_to_live", 3600)
    _key_cache[device["device_id"]] = (pem, key_id, time.time(), ttl)
    return pem, key_id
CLIENT_DOC_ID = "375801096012207349486705547963"   # every Bloks action call uses this one
BLOKS_VERSIONING_ID = "9f6640a4dfe5a7dbef8a547602beb113245c252866cda233a02a797683c2b120"
STYLES_ID = "a8f4a1c2a3aae6ce1e5ac6aee64fbb75"
RESULTS_FILE = "mobile_tokens.jsonl"


class LoginFailed(Exception):
    """Facebook refused the login or the 2FA code (wrong password, checkpoint, ...)."""


def encrypt_password(password, pem, key_id):
    """"#PWD_WILDE:2:<timestamp>:<base64 blob>" with the current (live-fetched) key.
    RSA padding is plain PKCS1v15, not OAEP - found by testing both against a
    real account (OAEP always came back "is_decryption_error", PKCS1v15 did not)."""
    pubkey = serialization.load_pem_public_key(pem.encode())
    ts = str(int(time.time()))
    aes_key = os.urandom(32)
    iv = os.urandom(12)
    enc = AESGCM(aes_key).encrypt(iv, password.encode("utf-8"), ts.encode())
    ciphertext, tag = enc[:-16], enc[-16:]
    rsa_enc = pubkey.encrypt(aes_key, padding.PKCS1v15())
    payload = bytes([1, key_id]) + iv + struct.pack("<H", len(rsa_enc)) + rsa_enc + tag + ciphertext
    b64 = base64.b64encode(payload).decode()
    return f"#PWD_{PWD_SOURCE}:2:{ts}:{b64}"


def new_device():
    """A fresh, self-consistent device identity. Keep it (save it) per account,
    so later logins for the same account look like the same phone."""
    return {
        "device_id": str(uuid.uuid4()).upper(),
        "secure_family_device_id": str(uuid.uuid4()).upper(),
        "machine_id": base64.urlsafe_b64encode(os.urandom(18)).decode().rstrip("=")[:24],
        "cloud_trust_token": f"{uuid.uuid4()}".upper(),
        "waterfall_id": uuid.uuid4().hex,
    }


def _headers(device):
    return {
        "User-Agent": mobile.USER_AGENT,
        "Content-Type": "application/x-www-form-urlencoded",
        "x-graphql-client-library": "pando",
        "x-fb-http-engine": "Tigon/Liger",
        "x-fb-integrity-machine-id": device["machine_id"],
        "Authorization": APP_AUTH,
    }


def _nt_context():
    return {"theme_params": [{"design_system_name": "FDS",
                              "value": ["BLUEPRINT_TEST_ROUNDED_CORNERS_NO_GUTTERS", "DEFAULT"]}],
            "pixel_ratio": 3, "styles_id": STYLES_ID, "bloks_version": BLOKS_VERSIONING_ID}


def _send(app_id, friendly_name, server_params, client_input_params, device, session):
    params = {"server_params": server_params, "client_input_params": client_input_params}
    variables = {
        "voiceover_enabled": "false", "should_include_delegate_page": True, "scale": 3,
        "nt_context": _nt_context(), "generic_attachment_tall_cover_image_height": 630,
        "include_workplace_fields": "false", "generic_attachment_tall_cover_image_width_no_scale": 400,
        "formatType": "concise",
        "params": {"bloks_versioning_id": BLOKS_VERSIONING_ID, "app_id": app_id,
                   "params": json.dumps(params)},
        "generic_attachment_tall_cover_image_width": 1200, "device": "iphone",
        "generic_attachment_small_cover_image_height": 120,
        "generic_attachment_small_cover_image_width": 120, "is_pando": True,
    }
    data = {"method": "post", "pretty": "false", "format": "json", "server_timestamps": "true",
            "locale": "en_GB", "purpose": "fetch", "fb_api_req_friendly_name": friendly_name,
            "client_doc_id": CLIENT_DOC_ID, "fb_api_client_context": '{"is_background":"0"}',
            "variables": json.dumps(variables)}
    r = session.post(mobile.URL, data=data, headers=_headers(device), timeout=30)
    return r.text


def _unescape(text):
    return text.replace('\\\\\\"', '"').replace('\\"', '"').replace('\\/', '/')


def _find_access_token(text):
    """Escaping depth varies (plain JSON vs. JSON nested inside a Bloks string
    inside more JSON), so this ignores it and just looks for the token shape
    directly: EAA followed by alphanumerics, stopping at the first backslash
    or quote however many of either precede the real closing quote."""
    m = re.search(r'(EAA[A-Za-z0-9]{50,})', text)
    return m.group(1) if m else None


def _find_uid(text):
    m = re.search(r'"uid\\*":\\*"?(\d+)', _unescape(text))
    return m.group(1) if m else None


def _find_two_step_context(text):
    """(context, flow_source), wherever they show up: Facebook sends them under
    a few different key-tuple shapes depending on whether the account has one
    2FA method (straight to the code form) or several (an entrypoint/method
    picker screen first) - so this only anchors on the two keys both shapes
    always put first, not the whole tuple. flow_source itself also varies
    (seen: "two_factor_login", "pre_authentication") and must be echoed back
    as sent, not assumed, or the entrypoint/verify_code calls fail."""
    norm = _unescape(text)
    i = norm.find('"two_step_verification_context" "flow_source"')
    if i < 0:
        return None, None
    j = norm.find(') (dkc "', i)  # end of the keys tuple -> start of the values tuple
    if j < 0:
        return None, None
    rest = norm[j + len(') (dkc "'):]
    m = re.match(r'((?:[^"\\]|\\.)*)"\s*"((?:[^"\\]|\\.)*)"', rest)
    return (m.group(1), m.group(2)) if m else (None, None)


def _login_step(username, password_field, device, session):
    server_params = {
        "device_id": device["device_id"], "family_device_id": None,
        "INTERNAL__latency_qpl_marker_id": 36707139, "is_from_aymh": 0, "login_source": "Login",
        "is_from_landing_page": 0, "login_credential_type": "none", "is_from_assistive_id": 0,
        "left_nav_button_action": "NONE", "two_step_login_type": "one_step_login",
        "login_entry_point": "logged_out", "server_login_source": "login",
        "is_from_empty_password": 0, "layered_homepage_experiment_group": "not_in_experiment",
        "waterfall_id": device["waterfall_id"], "password_text_input_id": "75jr04:119",
        "is_platform_login": 0, "should_trigger_override_login_2fa_action": 0, "caller": "gslr",
        "is_from_password_entry_page": 0, "credential_type": "password",
        "reg_flow_source": "login_home_native_integration_point", "is_from_logged_in_switcher": 0,
        "ar_event_source": "login_home_page", "INTERNAL__latency_qpl_instance_id": 43258277200283,
        "is_from_logged_out": 0, "is_caa_perf_enabled": 1,
        "offline_experiment_group": "caa_launch_fbios_combined_60_percent", "pw_encryption_try_count": 1,
        "access_flow_version": "pre_mt_behavior", "is_from_msplit_fallback": 0,
        "login_surface": "login_home", "should_trigger_override_login_success_action": 0,
        "username_text_input_id": "75jr04:118",
    }
    client_input_params = {
        "device_id": device["device_id"], "family_device_id": "", "zero_balance_state": "",
        "has_whatsapp_installed": 0, "event_flow": "login_manual", "aac": "",
        "machine_id": device["machine_id"], "cloud_trust_token": device["cloud_trust_token"],
        "openid_tokens": {}, "app_manager_id": "",
        "secure_family_device_id": device["secure_family_device_id"], "network_bssid": None,
        "accounts_list": [], "has_granted_read_phone_permissions": 0,
        "sso_token_map_json_string": "", "auth_secure_device_id": "", "event_step": "home_page",
        "encrypted_msisdn": "", "block_store_machine_id": "",
        "has_granted_read_contacts_permissions": 0, "login_attempt_count": 1,
        "client_known_key_hash": "", "headers_infra_flow_id": "", "blocked_uids": [],
        "sso_accounts_auth_data": [], "aymh_accounts": [], "try_num": 1,
        "should_show_nested_nta_from_aymh": 0, "fb_ig_device_id": [],
        "password_contains_non_ascii": "false", "password": password_field,
        "lois_settings": {"lois_token": ""}, "gms_incoming_call_retriever_eligibility": "client_not_supported",
        "contact_point": username,
    }
    return _send("com.bloks.www.bloks.caa.login.async.send_login_request",
                 "FBBloksActionRootQuery-com.bloks.www.bloks.caa.login.async.send_login_request",
                 server_params, client_input_params, device, session)


ENTRYPOINT_CLIENT_DOC_ID = "3034634316351605954861714155"  # FBBloksAppRootQuery for the 2FA method-picker screen


def _entrypoint_step(context, flow_source, device, session):
    """Some accounts (more than one 2FA method registered) get routed through
    this method-picker screen before the code form - calling verify_code.async
    directly with its context fails with a generic server error. This renders
    the screen, which carries forward a context verify_code.async accepts.
    flow_source must be echoed back exactly as the login step sent it
    ("two_factor_login", "pre_authentication", ... - varies by account) or
    this call itself fails."""
    server_params = {
        "INTERNAL_INFRA_screen_id": "6ifo1o:3",
        "two_step_verification_context": context,
        "device_id": device["device_id"],
        "cloud_trust_token": device["cloud_trust_token"],
        "flow_source": flow_source,
        "should_fallback_to_sms": 0,
        "machine_id": device["machine_id"],
    }
    client_input_params = {
        "machine_id": device["machine_id"],
        "device_id": device["device_id"],
        "is_whatsapp_installed": 1,
    }
    params = {"server_params": server_params, "client_input_params": client_input_params}
    app_id = "com.bloks.www.two_step_verification.entrypoint"
    variables = {
        "voiceover_enabled": "false", "should_include_delegate_page": True, "scale": 3,
        "nt_context": _nt_context(), "generic_attachment_tall_cover_image_height": 630,
        "include_workplace_fields": "false", "generic_attachment_tall_cover_image_width_no_scale": 400,
        "formatType": "concise",
        "params": {"bloks_versioning_id": BLOKS_VERSIONING_ID, "app_id": app_id,
                   "params": json.dumps(params)},
        "generic_attachment_tall_cover_image_width": 1200, "device": "iphone",
        "generic_attachment_small_cover_image_height": 120,
        "generic_attachment_small_cover_image_width": 120, "is_pando": True,
    }
    data = {"method": "post", "pretty": "false", "format": "json", "server_timestamps": "true",
            "locale": "en_GB", "purpose": "fetch",
            "fb_api_req_friendly_name": f"FBBloksAppRootQuery-{app_id}",
            "client_doc_id": ENTRYPOINT_CLIENT_DOC_ID, "fb_api_client_context": '{"is_background":"0"}',
            "variables": json.dumps(variables)}
    r = session.post(mobile.URL, data=data, headers=_headers(device), timeout=30)
    return r.text


def _verify_code_step(context, flow_source, code, device, session):
    server_params = {"challenge": "totp", "machine_id": device["machine_id"],
                      "two_step_verification_context": context,
                      "cloud_trust_token": device["cloud_trust_token"],
                      "flow_source": flow_source,
                      "INTERNAL__latency_qpl_instance_id": 148394325200200,
                      "device_id": None,
                      "INTERNAL__latency_qpl_marker_id": 36707139,
                      "spectra_reg_login_data": None}
    client_input_params = {"should_trust_device": 1, "device_id": device["device_id"], "code": code,
                           "family_device_id": "", "cloud_trust_token": device["cloud_trust_token"],
                           "block_store_machine_id": "", "auth_secure_device_id": "",
                           "network_bssid": None, "machine_id": device["machine_id"]}
    return _send("com.bloks.www.two_step_verification.verify_code.async",
                 "FBBloksActionRootQuery-com.bloks.www.two_step_verification.verify_code.async",
                 server_params, client_input_params, device, session)


def login(username, password, fakey=None, device=None, proxy=None):
    """(token, uid, device) for one account - device is the identity actually
    used (pass the account's saved one back in on later logins so repeat
    logins look like the same phone). Raises LoginFailed, with Facebook's own
    words, on a wrong password, a checkpoint, or a bad TOTP."""
    device = device or new_device()
    session = requests.Session()
    session.trust_env = False
    if proxy:
        session.proxies = {"http": proxy, "https": proxy}

    pem, key_id = fetch_password_key(device, session)
    password_field = encrypt_password(password, pem, key_id)
    text = _login_step(username, password_field, device, session)
    token = _find_access_token(text)
    if token:
        return token, _find_uid(text), device
    context, flow_source = _find_two_step_context(text)
    if context:
        if not fakey:
            raise LoginFailed("this account needs a TOTP code (--fakey) but none was given")
        entry_text = _entrypoint_step(context, flow_source, device, session)
        token = _find_access_token(entry_text)
        if token:
            return token, _find_uid(entry_text), device
        entry_context, entry_flow_source = _find_two_step_context(entry_text)
        if entry_context:
            context, flow_source = entry_context, entry_flow_source
        code = pyotp.TOTP(fakey.replace(" ", "")).now()
        text2 = _verify_code_step(context, flow_source, code, device, session)
        token = _find_access_token(text2)
        if token:
            return token, _find_uid(text2), device
        raise LoginFailed(_error_text(text2) or "no access_token after the TOTP step")
    raise LoginFailed(_error_text(text) or "no access_token and no 2FA step in the response")


def _error_text(text):
    norm = _unescape(text)
    for pat in (r'"title"\s*:\s*"([^"]{3,120})"', r'"message"\s*:\s*"([^"]{3,200})"',
                r'"error_message"\s*:\s*"([^"]{3,200})"'):
        m = re.search(pat, norm)
        if m:
            return m.group(1)
    return None


def _parse_accounts_file(path):
    """The pasted AdsPower-style blocks: name=... / username=... / password=... /
    fakey=... , one blank-line-separated block per account."""
    accounts, cur = [], {}
    for line in open(path, encoding="utf-8"):
        line = line.rstrip("\n")
        if not line.strip():
            if cur.get("username") and cur.get("password"):
                accounts.append(cur)
            cur = {}
            continue
        if "=" in line:
            k, _, v = line.partition("=")
            cur[k.strip()] = v.strip()
    if cur.get("username") and cur.get("password"):
        accounts.append(cur)
    return accounts


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--username", help="the account's login id / email / phone")
    ap.add_argument("--password", help="the account's password")
    ap.add_argument("--fakey", help="the account's 2FA (TOTP) secret, base32")
    ap.add_argument("--accounts", help="a file of pasted account blocks instead of one account (no DB)")
    ap.add_argument("--import-accounts", help="pasted account blocks -> mobile_accounts table, no login")
    ap.add_argument("--purpose", choices=author_db.MOBILE_PURPOSES,
                     help="with --import-accounts: what the accounts are for (default: likes; "
                          "an account already in the table keeps its purpose)")
    ap.add_argument("--set-purpose", choices=author_db.MOBILE_PURPOSES,
                     help="change the purpose of the accounts named in --usernames")
    ap.add_argument("--usernames", help="with --set-purpose: account names, comma separated")
    ap.add_argument("--db", action="store_true", help="log in accounts from the mobile_accounts table")
    ap.add_argument("--all", action="store_true", help="with --db: also re-login accounts that already have a token")
    ap.add_argument("--proxy", help="http://user:pass@host:port (default: no proxy)")
    ap.add_argument("--delay", type=float, default=8.0,
                     help="seconds to wait between accounts in a batch (default 8)")
    args = ap.parse_args()

    if args.set_purpose:
        names = [n.strip() for n in (args.usernames or "").split(",") if n.strip()]
        if not names:
            sys.exit("--set-purpose needs --usernames name1,name2")
        known = {a["username"] for a in author_db.mobile_accounts()}
        missing = [n for n in names if n not in known]
        if missing:
            sys.exit(f"not in mobile_accounts: {', '.join(missing)} - nothing changed")
        print(f"{author_db.set_mobile_purpose(names, args.set_purpose)} account(s) are now "
              f"for {args.set_purpose}.")
        return

    if args.import_accounts:
        n = 0
        for a in _parse_accounts_file(args.import_accounts):
            author_db.upsert_mobile_account(a["username"], a["password"], a.get("fakey"), a.get("proxy"),
                                            purpose=args.purpose)
            n += 1
        print(f"{n} account(s) imported into mobile_accounts.")
        return

    if args.db:
        _run_db_batch(args)
        return

    if args.accounts:
        jobs = [{"username": a["username"], "password": a["password"], "fakey": a.get("fakey"),
                 "proxy": _account_proxy(a) or args.proxy} for a in _parse_accounts_file(args.accounts)]
    elif args.username and args.password:
        jobs = [{"username": args.username, "password": args.password, "fakey": args.fakey,
                 "proxy": args.proxy}]
    else:
        sys.exit("give --username/--password/--fakey, --accounts <file>, --import-accounts <file>, or --db")

    print(f"{len(jobs)} account(s) to log in, {args.delay:g}s apart.")
    ok = 0
    with open(RESULTS_FILE, "a") as out:
        for i, job in enumerate(jobs):
            if i > 0 and args.delay > 0:
                time.sleep(args.delay)
            print(f"[{i + 1}/{len(jobs)}] logging in {job['username']} ...", flush=True)
            try:
                token, uid, _ = login(job["username"], job["password"], job["fakey"], proxy=job["proxy"])
                tag = mobile.token_tag(token)
                out.write(json.dumps({"username": job["username"], "uid": uid, "tag": tag,
                                      "token": token}) + "\n")
                out.flush()
                print(f"  OK   - {job['username']}: token {tag} (uid {uid}) - saved to {RESULTS_FILE}")
                ok += 1
            except LoginFailed as e:
                print(f"  FAIL - {job['username']}: {e}")
            except Exception as e:
                print(f"  ERROR - {job['username']}: {type(e).__name__}: {e}")
    print(f"Done: {ok} of {len(jobs)} account(s) logged in.")


def _run_db_batch(args):
    accounts = author_db.mobile_accounts(need_login_only=not args.all)
    if not accounts:
        print("No accounts need a login (use --all to re-login everyone).")
        return
    print(f"{len(accounts)} account(s) to log in, {args.delay:g}s apart.")
    ok = 0
    for i, a in enumerate(accounts):
        if i > 0 and args.delay > 0:
            time.sleep(args.delay)
        print(f"[{i + 1}/{len(accounts)}] logging in {a['username']} ...", flush=True)
        proxy = _account_proxy(a) or args.proxy
        try:
            token, uid, device = login(a["username"], a["password"], a.get("fakey"),
                                        device=a.get("device"), proxy=proxy)
            author_db.save_mobile_login(a["username"], token, uid, device)
            tag = mobile.token_tag(token)
            print(f"  OK   - {a['username']}: token {tag} (uid {uid})")
            ok += 1
        except LoginFailed as e:
            author_db.save_mobile_login_failure(a["username"], e)
            print(f"  FAIL - {a['username']}: {e}")
        except Exception as e:
            author_db.save_mobile_login_failure(a["username"], f"{type(e).__name__}: {e}")
            print(f"  ERROR - {a['username']}: {type(e).__name__}: {e}")
    print(f"Done: {ok} of {len(accounts)} account(s) logged in.")


def _account_proxy(a):
    """A "proxy" field in the pasted block, host:port:user:pass (the format the
    account export uses) -> http://user:pass@host:port. proxyid/proxytype alone
    aren't resolvable here (they point at a saved proxy list this script
    doesn't have), so add a "proxy" line per account to use one."""
    raw = a.get("proxy")
    if not raw:
        return None
    parts = raw.split(":")
    if len(parts) == 4:
        host, port, user, pwd = parts
        return f"http://{user}:{pwd}@{host}:{port}"
    if len(parts) == 2:
        host, port = parts
        return f"http://{host}:{port}"
    return None


if __name__ == "__main__":
    main()
