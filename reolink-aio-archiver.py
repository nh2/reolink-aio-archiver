import asyncio
import json
import argparse
import aiohttp
import sqlite3
import calendar
import getpass
import sys
from pathlib import Path
from datetime import datetime, timedelta, date
from reolink_aio.api import Host
from reolink_aio.enums import VodRequestType
from reolink_aio.exceptions import ApiError

# Workaround for "Fix VOD_file.size returning string when types say it's int",
# see https://github.com/starkillerOG/reolink_aio/pull/149
def vod_size_to_int(x: str) -> int:
    return int(x)

def parse_datetime(dt_str):
    """
    Parses a date string using ISO format (YYYY-MM-DD or YYYY-MM-DD HH:MM:SS).
    """
    try:
        return datetime.fromisoformat(dt_str)
    except ValueError:
        raise argparse.ArgumentTypeError(f"Invalid date format: {dt_str}. Use ISO format (YYYY-MM-DD or YYYY-MM-DD HH:MM:SS).")

class CachedVodFile:
    def __init__(self, data_dict):
        self.file_name = data_dict['file_name']
        self.size = data_dict['size']
        self.start_time = datetime.fromisoformat(data_dict['start_time'])
        self.data = data_dict['data']
        self.triggers = data_dict['triggers']
        # stream_name is assigned during processing
        self.stream_name = None

def init_cache_db(db_path):
    conn = sqlite3.connect(db_path)
    c = conn.cursor()
    c.execute('''
        CREATE TABLE IF NOT EXISTS month_status (
            host_uid TEXT,
            stream TEXT,
            month_key TEXT, -- YYYY-MM
            active_days_json TEXT,
            updated_at TEXT, -- ISO 8601
            PRIMARY KEY (host_uid, stream, month_key)
        )
    ''')
    c.execute('''
        CREATE TABLE IF NOT EXISTS day_files (
            host_uid TEXT,
            stream TEXT,
            day_key TEXT, -- YYYY-MM-DD
            files_json TEXT,
            updated_at TEXT, -- ISO 8601
            PRIMARY KEY (host_uid, stream, day_key)
        )
    ''')
    conn.commit()
    return conn

def get_cached_month_status(conn, host_uid, stream, month_key):
    c = conn.cursor()
    c.execute('SELECT active_days_json FROM month_status WHERE host_uid=? AND stream=? AND month_key=?',
              (host_uid, stream, month_key))
    row = c.fetchone()
    if row:
        return json.loads(row[0])
    return None

def set_cached_month_status(conn, host_uid, stream, month_key, active_days_list):
    c = conn.cursor()
    c.execute('''
        INSERT OR REPLACE INTO month_status (host_uid, stream, month_key, active_days_json, updated_at)
        VALUES (?, ?, ?, ?, ?)
    ''', (host_uid, stream, month_key, json.dumps(active_days_list), datetime.now().isoformat()))
    conn.commit()

def get_cached_day_files(conn, host_uid, stream, day_key):
    c = conn.cursor()
    c.execute('SELECT files_json FROM day_files WHERE host_uid=? AND stream=? AND day_key=?',
              (host_uid, stream, day_key))
    row = c.fetchone()
    if row:
        file_dicts = json.loads(row[0])
        return [CachedVodFile(fd) for fd in file_dicts]
    return None

def set_cached_day_files(conn, host_uid, stream, day_key, files):
    # Serialize files
    file_dicts = []
    for f in files:
        file_dicts.append({
            'file_name': f.file_name,
            'size': f.size,
            'start_time': f.start_time.isoformat(),
            'data': f.data,
            'triggers': f.triggers
        })

    c = conn.cursor()
    c.execute('''
        INSERT OR REPLACE INTO day_files (host_uid, stream, day_key, files_json, updated_at)
        VALUES (?, ?, ?, ?, ?)
    ''', (host_uid, stream, day_key, json.dumps(file_dicts), datetime.now().isoformat()))
    conn.commit()


async def download_file_atomic(session, url, dest_path, retries=3, retry_delay=5.0):
    """
    Downloads a file to a temporary .part file, then renames it to the final
    destination only upon successful completion. Includes retry logic.
    """
    temp_path = dest_path.with_name(dest_path.name + ".part")

    for attempt in range(1, retries + 1):
        try:
            # Disable SSL verification for local IP camera downloads
            async with session.get(url, timeout=900, ssl=False) as response:
                if response.status == 200:
                    with temp_path.open('wb') as f:
                        while True:
                            chunk = await response.content.read(1024 * 64)
                            if not chunk:
                                break
                            f.write(chunk)

                    # Download complete, rename to final filename
                    temp_path.rename(dest_path)
                    return True
                else:
                    print(f"    [!] HTTP {response.status} (Attempt {attempt}/{retries})")

        except Exception as e:
            print(f"    [!] Download error: {e} (Attempt {attempt}/{retries})")
            if attempt < retries:
                await asyncio.sleep(retry_delay)

        finally:
            # Cleanup temp file on failure or before retry
            if not dest_path.exists() and temp_path.exists():
                try:
                    temp_path.unlink()
                except OSError:
                    pass

    return False

async def main():
    parser = argparse.ArgumentParser(description="Download Reolink SD card media and metadata.")

    # Connection args
    parser.add_argument("--ip", required=True, help="Camera IP address")
    parser.add_argument("--username", default="admin", help="Camera username")

    password_group = parser.add_mutually_exclusive_group(required=True)
    password_group.add_argument("--password", help="Camera password. WARNING: Not recommended as it makes the password appear in the local computer's process list.")
    password_group.add_argument("--password-file", help="Read camera password from a file.")
    password_group.add_argument("--ask-password", action="store_true", help="Prompt for camera password from stdin.")

    parser.add_argument("--port", type=int, default=None, help="Camera HTTP/HTTPS port")
    parser.add_argument("--use-https", action="store_true", help="Enforce use of HTTPs. Without this, the reolink-aio library will try to auto-discover some ports, thus not working if e.g. only the specific ports 443 for the main interface and port 9000 for the baichuan API are port-forwarded")
    parser.add_argument("--channel", type=int, default=0, help="Channel (0 for standalone, 1+ for NVR)")

    # Time window args (Mutually exclusive)
    time_group = parser.add_mutually_exclusive_group()
    time_group.add_argument("--days", type=int, default=1, help="Days to search back (default: 1)")
    time_group.add_argument("--start-time", type=parse_datetime, help="Start time (YYYY-MM-DD or ISO)")

    parser.add_argument("--end-time", type=parse_datetime, default=None, help="End time (YYYY-MM-DD or ISO). Defaults to now.")

    # Filtering args
    parser.add_argument("--newest-n", type=int, default=None, help="Download only the N newest files found in the range.")
    parser.add_argument("--stream", nargs="+", choices=["main", "sub", "ext"], default=["main", "sub"], help="Streams to search.")

    # Output args
    parser.add_argument("--out-dir", default="./reolink_backups", help="Output directory root")
    parser.add_argument("--cache-file", help="Path to sqlite DB for caching results to speed up repeated runs.")

    # Action flags
    parser.add_argument("--videos", action=argparse.BooleanOptionalAction, default=True, help="Download video/media files.")
    parser.add_argument("--metadata", action=argparse.BooleanOptionalAction, default=True, help="Write metadata JSON files.")

    # Retry args
    parser.add_argument("--retries", type=int, default=3, help="Number of retries for operations")
    parser.add_argument("--retry-delay", type=float, default=5.0, help="Seconds to wait between retries")

    args = parser.parse_args()

    password = None
    if args.password:
        password = args.password
    elif args.password_file:
        try:
            # We strip trailing newlines/carriage returns, but preserve other whitespace
            # as the user might have passwords with leading/trailing spaces.
            password = Path(args.password_file).read_text(encoding='utf-8').rstrip('\r\n')
        except Exception as e:
            print(f"Error reading password file: {e}", file=sys.stderr)
            sys.exit(1)
    elif args.ask_password:
        password = getpass.getpass("Camera password: ")

    base_dir = Path(args.out_dir)
    base_dir.mkdir(parents=True, exist_ok=True)

    # Initialize Host (allow library to auto-negotiate protocol, but set generous timeout)
    host = Host(args.ip, args.username, password, port=args.port, use_https=args.use_https, timeout=60)

    # Initialize Cache DB
    db_conn = None
    if args.cache_file:
        try:
            db_conn = init_cache_db(args.cache_file)
            print(f"Cache enabled using: {args.cache_file}")
        except Exception as e:
            print(f"Failed to initialize cache: {e}")
            return

    try:
        print(f"Connecting to {args.ip}...")
        await host.get_host_data()
        print(f"Connected: {host.nvr_name} (Model: {host.model})")

        # Determine Search Window
        now = datetime.now()
        if args.start_time:
            start_time = args.start_time
            end_time = args.end_time if args.end_time else now
        else:
            # Default to --days logic (Full days logic)
            # This prevents the camera from filtering out files that overlap day boundaries.
            end_time = now.replace(hour=23, minute=59, second=59, microsecond=0)
            start_date_raw = now - timedelta(days=args.days)
            start_time = start_date_raw.replace(hour=0, minute=0, second=0, microsecond=0)

        print(f"Search Window: {start_time} -> {end_time}")

        all_vod_files = []

        # ---------------------------------------------------------------------
        # Strategy:
        # 1. Use status_only=True to identify which days actually have content.
        # 2. Iterate through those days and fetch file lists day-by-day.
        # This avoids the "Response Code -16" (Send Failed) error on large ranges.
        # ---------------------------------------------------------------------

        for stream in args.stream:
            print(f"Scanning {stream} stream for recording days ({start_time} -> {end_time})...")

            active_days = set()

            # Helper to generate months in range
            def get_search_months(s, e):
                # Start at the first day of the start month
                curr = s.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
                while curr <= e:
                    yield curr
                    # Move to next month
                    days_in_month = calendar.monthrange(curr.year, curr.month)[1]
                    curr += timedelta(days=days_in_month)

            # Step 1: Get Calendar Status (Month by Month for Caching)
            for month_dt in get_search_months(start_time, end_time):
                month_key = month_dt.strftime("%Y-%m")
                month_end_day = calendar.monthrange(month_dt.year, month_dt.month)[1]
                month_end_dt = month_dt.replace(day=month_end_day, hour=23, minute=59, second=59)

                # Check cache validity
                # "always-invalidated for the month that is now... extend that cache invalidation by 24 hours"
                unsafe_threshold = now - timedelta(hours=24)
                is_cacheable_month = month_end_dt < unsafe_threshold

                days_found_in_month = None

                if db_conn and is_cacheable_month:
                    days_list = get_cached_month_status(db_conn, host.uid, stream, month_key)
                    if days_list is not None:
                        print(f"  [Cache] Hit for month status: {month_key}")
                        days_found_in_month = []
                        for d_str in days_list:
                            days_found_in_month.append(date.fromisoformat(d_str))

                if days_found_in_month is None:
                    # Cache miss or unsafe
                    req_start = month_dt
                    req_end = month_end_dt

                    for attempt in range(1, args.retries + 1):
                        try:
                            statuses, _ = await host.request_vod_files(
                                channel=args.channel,
                                start=req_start,
                                end=req_end,
                                stream=stream,
                                status_only=True,
                            )

                            days_found_in_month = []
                            if statuses:
                                # VOD_search_status is iterable and yields datetime.date objects
                                for status_obj in statuses:
                                    for day_date in status_obj:
                                        days_found_in_month.append(day_date)

                            if db_conn and is_cacheable_month:
                                d_strs = [d.isoformat() for d in days_found_in_month]
                                set_cached_month_status(db_conn, host.uid, stream, month_key, d_strs)

                            break # Success
                        except Exception as e:
                            print(f"  [Attempt {attempt}/{args.retries}] Status scan failed for {month_key}: {e}")
                            if attempt < args.retries:
                                await asyncio.sleep(args.retry_delay)
                            else:
                                raise e  # Re-raise unrecoverable error

                # Filter days to actual request range and add to active_days
                if days_found_in_month:
                    for day_date in days_found_in_month:
                        d_start = datetime.combine(day_date, datetime.min.time())
                        d_end = datetime.combine(day_date, datetime.max.time())

                        if d_end >= start_time and d_start <= end_time:
                            active_days.add(day_date)

            if not active_days:
                print(f"  -> No recordings found in {stream} stream.")
                continue

            sorted_days = sorted(list(active_days), reverse=True)
            print(f"  -> Found {len(sorted_days)} days with content.")

            # Step 2: Fetch Files Day-by-Day
            for day_date in sorted_days:
                # Convert date to datetime range (00:00:00 to 23:59:59)
                day_start = datetime.combine(day_date, datetime.min.time())
                day_end = datetime.combine(day_date, datetime.max.time()).replace(microsecond=0)

                # Clip the day range to the global requested range
                req_start = max(day_start, start_time)
                req_end = min(day_end, end_time)

                # Skip if the intersection is invalid
                if req_start > req_end:
                    continue

                # Cache check for Day Files
                is_cacheable_day = (now.date() - day_date).days >= 2
                day_key = day_date.isoformat()

                files = None

                if db_conn and is_cacheable_day:
                    cached_files = get_cached_day_files(db_conn, host.uid, stream, day_key)
                    if cached_files is not None:
                        print(f"  [Cache] Hit for files: {day_key} ({stream})")
                        files = cached_files

                if files is None:
                    print(f"  Retrieving files for range: {day_start} -> {day_end} ({stream})")
                    for attempt in range(1, args.retries + 1):
                        try:
                            # Request the FULL day to populate cache correctly
                            _, files = await host.request_vod_files(
                                channel=args.channel,
                                start=day_start,
                                end=day_end,
                                stream=stream,
                            )

                            if files is None:
                                files = []

                            if db_conn and is_cacheable_day:
                                set_cached_day_files(db_conn, host.uid, stream, day_key, files)

                            if files:
                                print(f"    -> Found {len(files)} files.")
                            else:
                                print(f"    -> No files returned.")

                            break
                        except Exception as e:
                            print(f"    [Attempt {attempt}/{args.retries}] Failed to list files: {e}")
                            if attempt < args.retries:
                                await asyncio.sleep(args.retry_delay)
                            else:
                                raise e  # Re-raise unrecoverable error

                # Filter files and add to all_vod_files
                filtered_files = []
                if files:
                    for f in files:
                        f.stream_name = stream

                        check_time = f.start_time
                        # Ensure we compare like with like. req_start/end are likely naive (local time).
                        if check_time.tzinfo is not None and req_start.tzinfo is None:
                             check_time = check_time.replace(tzinfo=None)

                        if check_time >= req_start and check_time <= req_end:
                            filtered_files.append(f)

                if filtered_files:
                     all_vod_files.extend(filtered_files)


        if not all_vod_files:
            print("\nNo files found in any stream.")
            return

        # Sort files by start_time (newest first)
        # VOD_file has a 'start_time' (datetime) attribute per typings.py
        all_vod_files.sort(key=lambda x: x.start_time, reverse=True)

        # Apply Newest-N Limit
        if args.newest_n and len(all_vod_files) > args.newest_n:
            print(f"Limiting results to the {args.newest_n} newest files.")
            all_vod_files = all_vod_files[:args.newest_n]

        # --- Filter existing files and calculate total size ---
        files_to_download = []
        skipped_count = 0
        total_files_in_scope = len(all_vod_files)

        print(f"\nAnalyzing {total_files_in_scope} files...")

        for vod_file in all_vod_files:
            remote_filename = vod_file.file_name
            clean_filename = remote_filename.lstrip('/')

            # Subdir structure: out_dir/{stream}/{remote_path}
            stream_dir = base_dir / vod_file.stream_name
            media_path = stream_dir / clean_filename
            json_path = media_path.with_suffix('.json')

            # Determine if work is needed
            video_done = not args.videos or media_path.exists()
            json_done = not args.metadata or json_path.exists()

            if video_done and json_done:
                skipped_count += 1
            else:
                files_to_download.append(vod_file)

        if not files_to_download:
            print("All requested files/metadata already exist. Sync complete.")
            return

        # Calculate sizes for progress
        total_bytes_to_download = 0
        has_invalid_size = False

        if args.videos:
            for vod_file in files_to_download:
                remote_filename = vod_file.file_name
                clean_filename = remote_filename.lstrip('/')
                stream_dir = base_dir / vod_file.stream_name
                media_path = stream_dir / clean_filename

                # Only count size if we actually plan to download the video
                size = vod_size_to_int(vod_file.size)
                if not media_path.exists():
                    if size <= 0:
                        has_invalid_size = True
                        print(f"Encountered entry without with invalid size {size}, will skip Bytes progress reporting")
                    total_bytes_to_download += size

        bytes_downloaded_so_far = 0

        print(f"Skipping {skipped_count} fully synced entries.")
        print(f"Queueing {len(files_to_download)} entries for processing.\n")

        async with aiohttp.ClientSession() as session:
            for idx, vod_file in enumerate(files_to_download):
                remote_filename = vod_file.file_name
                file_size = vod_size_to_int(vod_file.size)

                clean_filename = remote_filename.lstrip('/')
                stream_dir = base_dir / vod_file.stream_name
                media_path = stream_dir / clean_filename
                json_path = media_path.with_suffix('.json')

                # Calculate progress
                if args.videos and not has_invalid_size and total_bytes_to_download > 0:
                    percent_complete = (bytes_downloaded_so_far / total_bytes_to_download) * 100
                    percent_str = f"{percent_complete:.1f}%"
                elif not args.videos:
                    # If video downloading is disabled, progress based on count
                    percent_complete = (idx / len(files_to_download)) * 100
                    percent_str = f"{percent_complete:.1f}%"
                else:
                    percent_str = "?%"

                current_file_number = skipped_count + idx + 1

                print(f"{percent_str} done; processing {current_file_number} of {total_files_in_scope}: {vod_file.stream_name}/{clean_filename}")

                # Ensure directory exists
                if not media_path.parent.exists():
                    media_path.parent.mkdir(parents=True, exist_ok=True)

                # 1. Save Metadata
                if args.metadata and not json_path.exists():
                    try:
                        j = {
                            "data": vod_file.data,
                            "triggers": vod_file.triggers, # parsed by reolink_aio
                        }
                        json_path.write_text(
                            json.dumps(j, indent=4, default=str),
                            encoding='utf-8',
                        )
                    except Exception as e:
                        print(f"    [!] Failed to save metadata: {e}")

                # 2. Download Media
                if args.videos and not media_path.exists():
                    try:
                        _, download_url = await host.get_vod_source(
                            args.channel,
                            remote_filename,
                            request_type=VodRequestType.DOWNLOAD,
                        )

                        if download_url:
                            success = await download_file_atomic(
                                session,
                                download_url,
                                media_path,
                                retries=args.retries,
                                retry_delay=args.retry_delay,
                            )
                            if success:
                                bytes_downloaded_so_far += file_size
                            else:
                                print(f"    [!] Failed to download after {args.retries} retries")
                        else:
                            print(f"    [!] No URL returned for file")

                    except Exception as e:
                        print(f"    [!] Error initiating download: {e}")

    finally:
        await host.logout()
        print("\nDone.")

if __name__ == "__main__":
    asyncio.run(main())
