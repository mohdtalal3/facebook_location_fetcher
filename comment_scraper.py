import requests
import json
import time
import os
import base64
import re
from curl_cffi import requests as curl_requests
from dotenv import load_dotenv
import run_log

# Load environment variables from .env file
load_dotenv()

GRAPHQL = "https://www.facebook.com/api/graphql/"

# Base headers for all requests
BASE_HEADERS = {
    "user-agent": "Mozilla/5.0",
    "content-type": "application/x-www-form-urlencoded"
}

# FB_DTSG token (set by UI when provided)
FB_DTSG = ""

# Proxy for comment requests (rotating proxy from .env; None = direct connection)
_proxy_url = os.getenv('ROTATING_PROXY', '').strip() or os.getenv('PROXY', '').strip()
PROXIES = {'http': _proxy_url, 'https': _proxy_url} if _proxy_url else None

if PROXIES:
    run_log.log(f"Using proxy: {_proxy_url}")

# ========= RETRY HELPER =========
def retry_request(url, headers, data, proxies, cookies=None, max_retries=5):
    """Make a POST request with retry logic"""
    global PROXIES
    from proxy_utils import refresh_proxy, is_proxy_infra_error, is_ip_blocked
    import throttle

    for attempt in range(1, max_retries + 1):
        throttle.wait_if_paused("comments")
        try:
            r = requests.post(url, headers=headers, data=data, proxies=proxies, cookies=cookies, timeout=30)
            # Facebook rate limit: pause the comment stream, then keep retrying
            if throttle.is_rate_limited(r.text, r.status_code):
                throttle.trigger("comments")
                throttle.wait_if_paused("comments")
                continue
            if r.status_code == 200:
                return r
            if is_proxy_infra_error(status_code=r.status_code):
                run_log.log(f"  🚫 Attempt {attempt}/{max_retries}: Proxy error (HTTP {r.status_code})")
                new_p = refresh_proxy(proxies)
                if new_p:
                    proxies = new_p
                    PROXIES = new_p
            elif is_ip_blocked(status_code=r.status_code, response_text=r.text):
                run_log.log(f"  🛑 Attempt {attempt}/{max_retries}: Facebook blocked this IP (HTTP {r.status_code})")
                new_p = refresh_proxy(proxies)
                if new_p:
                    proxies = new_p
                    PROXIES = new_p
            else:
                run_log.log(f"  ⚠️ Attempt {attempt}/{max_retries}: Status {r.status_code}")
        except requests.exceptions.ProxyError as e:
            run_log.log(f"  🚫 Attempt {attempt}/{max_retries}: Proxy unreachable")
            new_p = refresh_proxy(proxies)
            if new_p:
                proxies = new_p
                PROXIES = new_p
        except Exception as e:
            if is_proxy_infra_error(exc=e):
                run_log.log(f"  🚫 Attempt {attempt}/{max_retries}: Proxy connection error")
                new_p = refresh_proxy(proxies)
                if new_p:
                    proxies = new_p
                    PROXIES = new_p
            else:
                run_log.log(f"  ⚠️ Attempt {attempt}/{max_retries}: {str(e)}")

        if attempt < max_retries:
            wait_time = attempt * 2
            run_log.log(f"  ⏳ Retrying in {wait_time} seconds...")
            time.sleep(wait_time)

    raise Exception(f"Failed after {max_retries} attempts")

# ===== PAYLOADS =====

# doc_id for CometSinglePostDialogContentQuery (first page of comments, uses storyID)
DIALOG_DOC_ID = "40786070794317455"
# doc_id for CommentsListComponentsPaginationQuery (subsequent pages, uses feedback id)
PAGINATION_DOC_ID = "27806180149070312"


def build_story_id(post_id, cookies=None):
    """Build the base64-encoded storyID from a post id.
    Format: S:_I<uid>:<post_id>:<post_id>
    Uses the viewer's c_user when available, otherwise the post id itself."""
    user_id = "0"
    if cookies and "c_user" in cookies:
        user_id = cookies["c_user"]
    else:
        user_id = post_id
    raw = f"S:_I{user_id}:{post_id}:{post_id}"
    return base64.b64encode(raw.encode()).decode()


def normalize_story_id(story_id, cookies=None):
    """Accept an encoded storyID, an old-style feedback id, or a raw post id
    and return the encoded storyID needed by the dialog query."""
    try:
        decoded = base64.b64decode(story_id).decode("utf-8")
    except Exception:
        decoded = story_id

    if decoded.startswith("S:_I"):
        return story_id  # already a storyID

    if decoded.startswith("feedback:"):
        post_id = decoded.split(":", 1)[1]
    elif decoded.isdigit():
        post_id = decoded
    else:
        raise ValueError(f"Cannot determine post id from: {story_id}")

    return build_story_id(post_id, cookies)


def comments_payload(story_id, cookies=None):
    # Extract user ID from cookies if available
    user_id = "0"
    if cookies and "c_user" in cookies:
        user_id = cookies["c_user"]

    return {
        "av": user_id,
        "__aaid": "0",
        "__user": user_id,
        "__a": "1",
        "__comet_req": "15",
        "fb_dtsg": FB_DTSG if FB_DTSG else "",
        "fb_api_caller_class": "RelayModern",
        "fb_api_req_friendly_name": "CometSinglePostDialogContentQuery",
        "server_timestamps": "true",
        "doc_id": DIALOG_DOC_ID,
        "variables": json.dumps({
            "feedbackSource": 2,
            "feedLocation": "POST_PERMALINK_DIALOG",
            "focusCommentID": None,
            "privacySelectorRenderLocation": "COMET_STREAM",
            "renderLocation": "permalink",
            "scale": 2,
            "shouldChangeNodeFieldName": True,
            "storyID": story_id,
            "useDefaultActor": False,
            "__relay_internal__pv__CometSinglePostDialogContent_isFloatingCTAEnabledrelayprovider": False,
            "__relay_internal__pv__GHLShouldChangeAdIdFieldNamerelayprovider": True,
            "__relay_internal__pv__GHLShouldChangeSponsoredDataFieldNamerelayprovider": True,
            "__relay_internal__pv__CometFeedStory_enable_reactor_facepilerelayprovider": False,
            "__relay_internal__pv__CometFeedStory_enable_social_bubblesrelayprovider": False,
            "__relay_internal__pv__CometFeedStory_enable_post_permalink_white_space_clickrelayprovider": False,
            "__relay_internal__pv__CometUFICommentActionLinksRewriteEnabledrelayprovider": True,
            "__relay_internal__pv__IsWorkUserrelayprovider": False,
            "__relay_internal__pv__CometUFICommentAvatarStickerAnimatedImagerelayprovider": False,
            "__relay_internal__pv__CometUFICommentActionLinkStableIDsrelayprovider": False,
            "__relay_internal__pv__TestPilotShouldIncludeDemoAdUseCaserelayprovider": False,
            "__relay_internal__pv__FBReels_deprecate_short_form_video_context_gkrelayprovider": True,
            "__relay_internal__pv__CometUFI_dedicated_comment_routable_dialog_gkrelayprovider": True,
            "__relay_internal__pv__FBReels_enable_view_dubbed_audio_type_gkrelayprovider": True,
            "__relay_internal__pv__CometFeedShareMedia_shouldPrefetchShareImagerelayprovider": True,
            "__relay_internal__pv__CometImmersivePhotoCanUserDisable3DMotionrelayprovider": False,
            "__relay_internal__pv__WorkCometIsEmployeeGKProviderrelayprovider": False,
            "__relay_internal__pv__IsMergQAPollsrelayprovider": False,
            "__relay_internal__pv__FBReelsMediaFooter_comet_enable_reels_ads_gkrelayprovider": True,
            "__relay_internal__pv__CometUFIReactionsEnableShortNamerelayprovider": False,
            "__relay_internal__pv__GeminiUFISaveToKnowledgeHubGKrelayprovider": False,
            "__relay_internal__pv__CometUFIShareActionMigrationrelayprovider": True,
            "__relay_internal__pv__CometUFISingleLineUFIrelayprovider": True,
            "__relay_internal__pv__relay_provider_comet_ufi_ssr_seo_deferrelayprovider": True,
            "__relay_internal__pv__FBReelsIFUTileContent_reelsIFUPlayOnHoverrelayprovider": True,
            "__relay_internal__pv__StoriesShouldEnablePhotosensitiveContentWarningrelayprovider": True,
            "__relay_internal__pv__ShouldEnableBakedInTextStoriesrelayprovider": True,
            "__relay_internal__pv__StoriesShouldIncludeFbNotesrelayprovider": True,
            "__relay_internal__pv__ProfileCometSeoIsViewerLoggedOutrelayprovider": False
        })
    }


def pagination_payload(feedback_id, cursor=None, cookies=None):
    # Extract user ID from cookies if available
    user_id = "0"
    if cookies and "c_user" in cookies:
        user_id = cookies["c_user"]

    return {
        "av": user_id,
        "__user": user_id,
        "__a": "1",
        "fb_dtsg": FB_DTSG if FB_DTSG else "",
        "fb_api_caller_class": "RelayModern",
        "server_timestamps": "true",
        "doc_id": PAGINATION_DOC_ID,
        "variables": json.dumps({
            "commentsAfterCount": -1,
            "commentsAfterCursor": cursor,
            "commentsBeforeCount": None,
            "commentsBeforeCursor": None,
            "commentsIntentToken": None,
            "feedLocation": "POST_PERMALINK_DIALOG",
            "focusCommentID": None,
            "scale": 2,
            "useDefaultActor": False,
            "id": feedback_id,
            "__relay_internal__pv__CometUFICommentAutoTranslationTyperelayprovider": "AUTO_TRANSLATE",
            "__relay_internal__pv__CometUFICommentAvatarStickerAnimatedImagerelayprovider": False,
            "__relay_internal__pv__CometUFICommentActionLinksRewriteEnabledrelayprovider": True,
            "__relay_internal__pv__IsWorkUserrelayprovider": False
        })
    }


def replies_payload(comment_feedback_id, expansion_token, cookies=None):
    # Extract user ID from cookies if available
    user_id = "0"
    if cookies and "c_user" in cookies:
        user_id = cookies["c_user"]
    
    return {
        "av": user_id,
        "__user": user_id,
        "__a": "1",
        "fb_dtsg": FB_DTSG if FB_DTSG else "",
        "fb_api_caller_class": "RelayModern",
        "server_timestamps": "true",
        "doc_id": "26570577339199586",
        "variables": json.dumps({
            "clientKey": None,
            "expansionToken": expansion_token,
            "feedLocation": "POST_PERMALINK_DIALOG",
            "focusCommentID": None,
            "scale": 2,
            "useDefaultActor": False,
            "id": comment_feedback_id,
            "__relay_internal__pv__CometUFICommentAutoTranslationTyperelayprovider": "AUTO_TRANSLATE",
            "__relay_internal__pv__CometUFICommentAvatarStickerAnimatedImagerelayprovider": False,
            "__relay_internal__pv__CometUFICommentActionLinksRewriteEnabledrelayprovider": True,
            "__relay_internal__pv__IsWorkUserrelayprovider": False
        })
    }

# ===== FETCH COMMENTS =====
import json

def fb_json(response_text):
    """
    Facebook GraphQL sometimes returns:
    for (;;);
    {json}
    {json}

    This extracts the first valid JSON object safely.
    """
    text = response_text.strip()

    # Remove for (;;);
    if text.startswith("for (;;);"):
        text = text[len("for (;;);"):]

    # Keep only first JSON object
    first = text.split("\n")[0].strip()

    return json.loads(first)


def extract_post_info(node_v2):
    """Extract post story id and first media id from the dialog response story node."""
    post_info = {
        "post_story_id": node_v2.get("id"),
        "media_id": None
    }
    for attachment in node_v2.get("attachments", []):
        media = attachment.get("media", {})
        if media and media.get("id"):
            post_info["media_id"] = media.get("id")
            break
    return post_info


def parse_dialog_comments(j):
    """Extract the comments block from a CometSinglePostDialogContentQuery response."""
    return (
        (j.get("data", {}).get("node_v2") or {})
         .get("comet_sections", {})
         .get("feedback", {})
         .get("story", {})
         .get("story_ufi_container", {})
         .get("story", {})
         .get("feedback_context", {})
         .get("feedback_target_with_context", {})
         .get("comment_list_renderer", {})
         .get("feedback", {})
         .get("comment_rendering_instance_for_feed_location", {})
         .get("comments", {})
    )


def parse_pagination_comments(j):
    """Extract the comments block from a CommentsListComponentsPaginationQuery response."""
    return (
        j.get("data", {})
         .get("node", {})
         .get("comment_rendering_instance_for_feed_location", {})
         .get("comments", {})
    )


def collect_comments(comments_block, results):
    edges = comments_block.get("edges", [])
    if not edges:
        return False

    for e in edges:
        n = e["node"]
        fb = n["feedback"]
        author = n.get("author") or {}

        # Extract reaction count
        reactors = fb.get("reactors", {})
        total_reactions = reactors.get("count_reduced", "0")

        results.append({
            # "comment_id": n["legacy_fbid"],
            "author": author.get("name"),
            "author_id": author.get("id"),
            "author_url": author.get("url"),
            "gender": (author.get("gender") or "").lower() or None,
            "text": (n.get("body") or {}).get("text", ""),
            "created_time": n.get("created_time"),
            "reaction_count": total_reactions,
            "_feedback_id": fb["id"],  # Internal use only (for fetching replies)
            "_expansion_token": fb["expansion_info"]["expansion_token"]  # Internal use only
        })

    page_info = comments_block.get("page_info") or {}
    return bool(page_info.get("end_cursor"))


def find_story_id(source_id, post_id):
    """The post's real storyID, read from its public page. Needed when the
    guessed one gets nothing: for some posts (events, profile picture updates,
    reels...) the last part is not the post id. None if the page has none."""
    for url in (f"https://www.facebook.com/{source_id}/posts/{post_id}",
                f"https://www.facebook.com/groups/{source_id}/posts/{post_id}"):
        try:
            html = curl_requests.get(url, impersonate="chrome124", proxies=PROXIES,
                                     timeout=30).text
        except Exception as e:
            run_log.log(f"  ⚠️ Could not open the post page: {run_log.mask(e)[:80]}")
            continue
        for encoded in set(re.findall(r'"(UzpfS[A-Za-z0-9+/=]+)"', html)):
            try:
                parts = base64.b64decode(encoded + "==").decode().split(":")
            except ValueError:
                continue
            # S:_I<owner>:<post_id>:<number>
            if len(parts) == 4 and parts[2] == str(post_id) and parts[3].isdigit():
                return encoded
    return None


def fetch_comments(story_id, cookies=None, source_id=None):
    results = []
    response_count = 0
    post_info = None
    feedback_id = None
    cursor = None
    has_more = True

    story_id = normalize_story_id(story_id, cookies)
    looked_up = False

    while has_more:
        if feedback_id is None:
            # First page: CometSinglePostDialogContentQuery (storyID based)
            headers = {**BASE_HEADERS, "x-fb-friendly-name": "CometSinglePostDialogContentQuery"}
            payload = comments_payload(story_id, cookies)
        else:
            # Subsequent pages: pagination query (real feedback id + cursor)
            headers = {**BASE_HEADERS, "x-fb-friendly-name": "CommentsListComponentsPaginationQuery"}
            payload = pagination_payload(feedback_id, cursor, cookies)

        r = retry_request(GRAPHQL, headers, payload, PROXIES, cookies=cookies)
        j = fb_json(r.text)

        # Save each JSON response for inspection
        response_count += 1
        # with open(f"response_{response_count}.json", "w", encoding="utf-8") as f:
        #     json.dump(j, f, ensure_ascii=False, indent=2)
        # run_log.log(f"💾 Saved response_{response_count}.json")

        if feedback_id is None:
            node_v2 = j.get("data", {}).get("node_v2") or {}
            if not node_v2 and source_id and not looked_up:
                looked_up = True
                post_id = base64.b64decode(story_id).decode().split(":")[2]
                real_id = find_story_id(source_id, post_id)
                if real_id:
                    story_id = real_id
                    continue
            if node_v2:
                # Real (pfbid-based) feedback id needed for pagination + post info
                feedback_id = (
                    node_v2.get("comet_sections", {})
                          .get("content", {})
                          .get("story", {})
                          .get("feedback", {})
                          .get("id")
                )
                if post_info is None:
                    post_info = extract_post_info(node_v2)
                    run_log.log(f"📎 Extracted post info: {post_info}")

            comments_block = parse_dialog_comments(j)
        else:
            comments_block = parse_pagination_comments(j)

        has_more = collect_comments(comments_block, results)
        cursor = (comments_block.get("page_info") or {}).get("end_cursor")

        if not feedback_id or not cursor:
            has_more = False

    return results, post_info

# ===== FETCH REPLIES =====

def fetch_replies(comment, cookies=None):
    headers = {**BASE_HEADERS, "x-fb-friendly-name": "Depth1CommentsListPaginationQuery"}
    r = retry_request(
        GRAPHQL,
        headers,
        replies_payload(comment["_feedback_id"], comment["_expansion_token"], cookies),
        PROXIES,
        cookies=cookies
    )

    j = fb_json(r.text)
    replies = []

    edges = (
        j.get("data", {})
         .get("node", {})
         .get("replies_connection", {})
         .get("edges", [])
    )

    for e in edges:
        n = e["node"]
        fb = n.get("feedback", {})
        author = n.get("author") or {}

        # Extract reaction count
        reactors = fb.get("reactors", {})
        total_reactions = reactors.get("count_reduced", "0")

        replies.append({
            # "reply_id": n["legacy_fbid"],
            "author": author.get("name"),
            "author_id": author.get("id"),
            "author_url": author.get("url"),
            "gender": (author.get("gender") or "").lower() or None,
            "text": (n.get("body") or {}).get("text", ""),
            "created_time": n.get("created_time"),
            "reaction_count": total_reactions
        })

    return replies


# ===== RUN =====

if __name__ == "__main__":
    # Encoded storyID (base64 of "S:_I<uid>:<post_id>:<post_id>")
    STORY_ID = "UzpfSTEwMDA0NDIyMTE2MDI2MDoxNjM4MTgwNTk3NjY1OTYzOjE2MzgxODA1OTc2NjU5NjM="
    POST_ID = "1638180597665963"  # The actual post ID

    all_data = []

    comments, post_info = fetch_comments(STORY_ID)
    
    # Add post info to the output
    output = {
        "post_info": post_info,
        "comments": []
    }

    for c in comments:
        # run_log.log(f"\n🗨️ {c['author']}: {c['text']}")
        c["replies"] = fetch_replies(c)

        # for r in c["replies"]:
        #     run_log.log(f"   ↳ {r['author']}: {r['text']}")

        output["comments"].append(c)

    # Enrich commenters with their profile About info (location, hometown, ...)
    enrich_comments_with_authors(output["comments"])

    # Create directory for this post
    os.makedirs(f"simple_post/{POST_ID}", exist_ok=True)
    
    # Save as {post_id}.json
    output_file = f"simple_post/{POST_ID}/{POST_ID}.json"
    with open(output_file, "w", encoding="utf-8") as f:
        json.dump(output, f, ensure_ascii=False, indent=2)

    run_log.log(f"💬 Saved to {output_file}")

