"""Check the iOS tokens in .env (FB_IOS_TOKENS): prints the total likes of a test post.

    python3 ios_likes_test.py                    # test post (a Walmart page post)
    python3 ios_likes_test.py --post <pfbid>     # another post

Good token:  "OK   - <tag>: total likes on the post: N"
Bad token:   "BAD  - <tag>: <why>"  (expired / logged out / refused)
Names and tokens are never printed. Uses each account's own bound proxy when
the token came from the DB (mobile_login.py --db); no proxy for .env tokens.
"""
import argparse
import base64
import sys

from dotenv import load_dotenv

load_dotenv()

import likes_fetcher_mobile as mobile  # noqa: E402

# a public Walmart page post (feedback id), the same one as in the captured HAR
TEST_TARGET = ("ZmVlZGJhY2s6cGZiaWQwdUdNcnVFb2F2bWtxYXM4bWNhenNIR1hheUZzOHZWVjJIMkJ0Q2Ey"
               "N1hUZGpDZ21EUHpxc0JDdWRUdVF4NUh6c2w=")


def total_likes(token, target, proxy=None):
    """Total reactions on the post, from one request. Raises if the token is bad."""
    client = mobile.Mobile(token, proxy)
    variables = {"target_id": target, "scale": 3, "include_workplace_fields": "false",
                 "count": 1, "is_pando": True}
    r = client._post(variables)
    body = r.json()
    err = body.get("error") or (body.get("errors") or [None])[0]
    if err:
        raise RuntimeError(f"code {err.get('code')}: {str(err.get('message'))[:100]}")
    node = (body.get("data") or {}).get("node")
    if not node:
        raise RuntimeError("no data for this post (token cannot read it)")
    return (node.get("reactors") or {}).get("count")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--post", help="pfbid of another post")
    args = ap.parse_args()
    target = (base64.b64encode(f"feedback:{args.post}".encode()).decode()
              if args.post else TEST_TARGET)

    accounts = mobile.load_accounts()
    if not accounts:
        sys.exit("No token: put FB_IOS_TOKENS=<token> in .env, or log in accounts with mobile_login.py --db")
    bad = 0
    for a in accounts:
        tag = mobile.token_tag(a["token"])
        try:
            print(f"OK   - {tag}: total likes on the post: {total_likes(a['token'], target, a['proxy']):,}")
        except Exception as e:
            bad += 1
            print(f"BAD  - {tag}: {e}")
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
