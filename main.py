import base64
import os
import time
import requests
import re
from html import unescape
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

# Import scraper modules
from comment_scraper import PROXIES
from post_scraper import fetch_posts as fetch_page_posts, extract_media as extract_page_media, parse_fb_response as parse_page_response
from group_post_scraper_v2 import fetch_posts as fetch_group_posts
from author_pipeline import fetch_comments_for_post, process_post_batch, record_authors
import author_db
import run_log


def extract_user_id_from_url(url, cookies=None):
    """Extract Facebook User ID from a profile URL"""
    # First, try to extract ID directly from URL
    url_patterns = [
        r'profile\.php\?id=(\d+)',
        r'/profile/(\d+)',
        r'id=(\d+)'
    ]
    
    for pattern in url_patterns:
        match = re.search(pattern, url)
        if match:
            user_id = match.group(1)
            print(f"  ✅ Found User ID in URL: {user_id}")
            return user_id
    
    # If no ID in URL, fetch the page and search in HTML
    # 3 attempts: transient degraded renders / login walls are common
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
        "Accept-Language": "en-US,en;q=0.9"
    }
    patterns = [
        r'fb://profile/(\d+)',           # BEST signal
        r'"profile_owner":"(\d+)"',
        r'"userID":"(\d+)"',
        r'owner_id=(\d+)'
    ]

    for attempt in range(1, 4):
        try:
            print(f"  No ID in URL, fetching page (attempt {attempt}/3): {url}")
            response = requests.get(url, headers=headers, cookies=cookies, proxies=PROXIES, timeout=20)
            html = response.text

            for pattern in patterns:
                match = re.search(pattern, html)
                if match:
                    user_id = match.group(1)
                    print(f"  ✅ Found User ID: {user_id}")
                    return user_id
            print(f"  ⚠️ User ID not found (attempt {attempt}/3)")
        except Exception as e:
            print(f"  ⚠️ Attempt {attempt}/3 error fetching URL: {e}")
        if attempt < 3:
            time.sleep(3)

    print("  ❌ User ID not found after 3 attempts (profile may be private or login wall)")
    return None


def extract_group_id_from_url(url, cookies=None):
    """Extract Facebook Group ID from a group URL"""
    # First, try to extract ID directly from URL
    url_patterns = [
        r'/groups/(\d+)',
        r'group_id=(\d+)',
        r'gid=(\d+)'
    ]
    
    for pattern in url_patterns:
        match = re.search(pattern, url)
        if match:
            group_id = match.group(1)
            print(f"  ✅ Found Group ID in URL: {group_id}")
            return group_id
    
    # If no ID in URL, fetch the page and search in HTML
    # 3 attempts: transient degraded renders / login walls are common
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
        "Accept-Language": "en-US,en;q=0.9"
    }
    patterns = [
        r'fb://group/(\d+)',              # BEST signal
        r'fb://group/\?id=(\d+)',         # iOS URL format
        r'"group_id":"(\d+)"',
        r'"groupID":"(\d+)"'
    ]

    for attempt in range(1, 4):
        try:
            print(f"  No ID in URL, fetching group page (attempt {attempt}/3): {url}")
            response = requests.get(url, headers=headers, cookies=cookies, proxies=PROXIES, timeout=20)
            html = response.text

            for pattern in patterns:
                match = re.search(pattern, html)
                if match:
                    group_id = match.group(1)
                    print(f"  ✅ Found Group ID: {group_id}")
                    return group_id
            print(f"  ⚠️ Group ID not found (attempt {attempt}/3)")
        except Exception as e:
            print(f"  ⚠️ Attempt {attempt}/3 error fetching URL: {e}")
        if attempt < 3:
            time.sleep(3)

    print("  ❌ Group ID not found after 3 attempts (group may be private or login wall)")
    return None


def extract_post_id_from_url(url, cookies=None):
    """Extract Facebook Post ID from a post URL"""
    
    # First, try to extract post ID directly from URL patterns (no fetch needed)
    url_patterns = [
        r'/groups/[^/]+/posts/(\d+)',           # /groups/MemeAddiction/posts/4471339869798423
        r'/posts/(\d+)',                         # /posts/123456
    ]
    
    for pattern in url_patterns:
        match = re.search(pattern, url)
        if match:
            post_id = match.group(1)
            print(f"  ✅ Found Post ID in URL: {post_id}")
            return post_id
    
    # If no direct pattern match, fetch the page and extract from HTML
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
        "Accept-Language": "en-US,en;q=0.9"
    }
    
    for attempt in range(1, 4):
        try:
            print(f"  No direct ID in URL, fetching post (attempt {attempt}/3): {url}")
            response = requests.get(url, headers=headers, cookies=cookies, proxies=PROXIES, timeout=20)
            html = response.text

            post_id = None

            # Method 1: Try storyID (works with authenticated requests)
            if cookies:
                story_id_match = re.search(r'"storyID":"([^"]+)"', html)
                if story_id_match:
                    story_id_encoded = story_id_match.group(1)
                    try:
                        # Decode base64 storyID
                        story_id_decoded = base64.b64decode(story_id_encoded).decode('utf-8')
                        print(f"  📝 Decoded storyID: {story_id_decoded}")

                        # Extract post ID (last segment after splitting by ':')
                        # Format: S:_USER_ID:POST_ID:POST_ID or similar
                        parts = story_id_decoded.split(':')
                        if len(parts) >= 2:
                            post_id = parts[-1]  # Last part is the post ID
                            print(f"  ✅ Found Post ID from storyID: {post_id}")
                            return post_id
                    except Exception as e:
                        print(f"  ⚠️ Could not decode storyID: {e}")

            # Method 2: Extract og:url meta tag (fallback for unauthenticated or if storyID fails)
            og_url_match = re.search(
                r'<meta property="og:url" content="([^"]+)"',
                html
            )

            if og_url_match:
                og_url = unescape(og_url_match.group(1))

                # Case 1: /posts/POST_ID/ (group posts) or /posts/.../POST_ID/ (user posts)
                m = re.search(r'/posts/(?:[^/]+/)?(\d+)', og_url)

                # Case 2: permalink.php?story_fbid=POST_ID
                if not m:
                    m = re.search(r'story_fbid=(\d+)', og_url)

                if m:
                    post_id = m.group(1)

            if post_id:
                print(f"  ✅ Found Post ID from og:url: {post_id}")
                return post_id

            print(f"  ⚠️ Post ID not found (attempt {attempt}/3)")

        except Exception as e:
            print(f"  ⚠️ Attempt {attempt}/3 error fetching URL: {e}")

        if attempt < 3:
            time.sleep(3)

    print("  ❌ Post ID not found after 3 attempts")
    return None


def display_menu():
    """Display the main menu"""
    print("\n" + "="*60)
    print("   📘 FACEBOOK SCRAPER")
    print("="*60)
    print("\nChoose what to scrape:")
    print("  1. Simple Post (just comments from a single post)")
    print("  2. Page Posts (posts + comments from a page)")
    print("  3. Group Posts (posts + comments from a group)")
    print("  4. Exit")
    print("="*60)


def scrape_simple_post():
    """Scrape comments from a single post"""
    print("\n--- SIMPLE POST SCRAPER ---")
    print("\nChoose input method:")
    print("  1. Enter Post URL (auto-extract ID)")
    print("  2. Enter Post ID directly")
    
    input_choice = input("Your choice (1 or 2): ").strip()
    
    post_id = None
    
    if input_choice == "1":
        post_url = input("Enter Post URL: ").strip()
        if not post_url:
            print("❌ Invalid URL")
            return
        
        # Extract post ID from URL
        post_id = extract_post_id_from_url(post_url)
        if not post_id:
            print("❌ Could not extract Post ID from URL")
            return
    
    elif input_choice == "2":
        post_id = input("Enter Post ID: ").strip()
        if not post_id:
            print("❌ Invalid post ID")
            return
    
    else:
        print("❌ Invalid choice")
        return
    
    print(f"\nFetching comments for post {post_id}...")
    comments, post_info = fetch_comments_for_post(post_id)

    # Record authors (user id, name, gender, comment count, location) in SQLite
    record_authors(comments)

    print(f"\n✅ Done! Authors saved to {author_db.DB_PATH}")


def scrape_page_posts():
    """Scrape posts and comments from a page"""
    print("\n--- PAGE POST SCRAPER ---")
    print("\nChoose input method:")
    print("  1. Enter Page URL (auto-extract ID)")
    print("  2. Enter Page/User ID directly")
    
    input_choice = input("Your choice (1 or 2): ").strip()
    
    page_id = None
    
    if input_choice == "1":
        page_url = input("Enter Page URL: ").strip()
        if not page_url:
            print("❌ Invalid URL")
            return
        
        # Extract user ID from URL
        page_id = extract_user_id_from_url(page_url)
        if not page_id:
            print("❌ Could not extract User ID from URL")
            return
    
    elif input_choice == "2":
        page_id = input("Enter Page/User ID: ").strip()
        if not page_id:
            print("❌ Invalid page ID")
            return
    
    else:
        print("❌ Invalid choice")
        return
    
    try:
        raw = input("How many posts to fetch? (0 or blank = unlimited): ").strip()
        count = int(raw) if raw else 0
    except ValueError:
        print("❌ Invalid number")
        return
    
    # Update the USER_ID in post_scraper
    import post_scraper
    post_scraper.USER_ID = page_id
    post_scraper.BASE_HEADERS["referer"] = f"https://www.facebook.com/profile.php?id={page_id}"
    run_log.set_source("page", page_id)
    
    print(f"\nFetching {count} posts from page {page_id} (batches of 10)...")
    resume = input("Resume from last saved position? (y/N): ").strip().lower() == "y"
    try:
        max_hours = float(input("Time limit in hours (0 = unlimited): ").strip() or "0")
    except ValueError:
        max_hours = 0
    fetch_page_posts(
        count,
        batch_size=5,
        on_batch_complete=lambda batch, total, limit: process_post_batch(batch, "page_post", source_id=page_id),
        resume=resume,
        max_hours=max_hours,
    )

    print(f"\n✅ Done! Authors saved to {author_db.DB_PATH}")


def scrape_group_posts():
    """Scrape posts and comments from a group"""
    print("\n--- GROUP POST SCRAPER ---")
    print("\nChoose input method:")
    print("  1. Enter Group URL (auto-extract ID)")
    print("  2. Enter Group ID directly")
    
    input_choice = input("Your choice (1 or 2): ").strip()
    
    group_id = None
    
    if input_choice == "1":
        group_url = input("Enter Group URL: ").strip()
        if not group_url:
            print("❌ Invalid URL")
            return
        
        # Extract group ID from URL
        group_id = extract_group_id_from_url(group_url)
        if not group_id:
            print("❌ Could not extract Group ID from URL")
            return
    
    elif input_choice == "2":
        group_id = input("Enter Group ID: ").strip()
        if not group_id:
            print("❌ Invalid group ID")
            return
    
    else:
        print("❌ Invalid choice")
        return
    
    try:
        raw = input("How many posts to fetch? (0 or blank = unlimited): ").strip()
        count = int(raw) if raw else 0
    except ValueError:
        print("❌ Invalid number")
        return
    
    # Update the GROUP_ID in group_post_scraper_v2
    import group_post_scraper_v2
    group_post_scraper_v2.GROUP_ID = group_id
    group_post_scraper_v2.HEADERS["referer"] = f"https://www.facebook.com/groups/{group_id}/"
    run_log.set_source("group", group_id)
    
    print(f"\nFetching {count} posts from group {group_id} (batches of 10)...")
    resume = input("Resume from last saved position? (y/N): ").strip().lower() == "y"
    try:
        max_hours = float(input("Time limit in hours (0 = unlimited): ").strip() or "0")
    except ValueError:
        max_hours = 0
    fetch_group_posts(
        count,
        batch_size=5,
        on_batch_complete=lambda batch, total, limit: process_post_batch(batch, "group_post", source_id=group_id),
        resume=resume,
        max_hours=max_hours,
    )

    print(f"\n✅ Done! Authors saved to {author_db.DB_PATH}")


def main():
    """Main function - GUI-like menu"""
    import location_filler
    location_filler.start_background()

    while True:
        display_menu()
        
        choice = input("\nEnter your choice (1-4): ").strip()
        
        if choice == "1":
            scrape_simple_post()
        elif choice == "2":
            scrape_page_posts()
        elif choice == "3":
            scrape_group_posts()
        elif choice == "4":
            print("\n👋 Goodbye!")
            break
        else:
            print("\n❌ Invalid choice. Please enter 1, 2, 3, or 4.")
        
        # Ask if user wants to continue
        if choice in ["1", "2", "3"]:
            continue_choice = input("\nPress Enter to return to menu (or 'q' to quit): ").strip().lower()
            if continue_choice == 'q':
                print("\n👋 Goodbye!")
                break


if __name__ == "__main__":
    main()
1